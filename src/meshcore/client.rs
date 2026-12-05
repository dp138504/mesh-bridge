//! Client for a MeshCore companion over TCP (openhop or stock firmware).
//!
//! One task owns the connection. Replies arrive strictly in order with no
//! request ids, and pushes can interleave, so commands go out one at a time.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use super::frame;
use super::proto::{ChannelMessage, Command, Frame, CHANNEL_SECRET_LEN};

const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
/// openhop's idle timeout counts only bytes we send.
const KEEPALIVE: Duration = Duration::from_secs(60);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// A channel slot the client (re)configures on every connect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelSpec {
    pub name: String,
    pub secret: [u8; CHANNEL_SECRET_LEN],
}

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// Handshake done and channels configured; `name` is our advert name.
    Connected {
        name: String,
    },
    Disconnected {
        reason: String,
    },
    /// `backlog` marks messages queued before this connection (drained at
    /// connect), which a relay should not repeat as if they were new.
    ChannelMessage {
        msg: ChannelMessage,
        backlog: bool,
    },
}

struct SendRequest {
    channel_idx: u8,
    text: String,
    done: oneshot::Sender<Result<()>>,
}

/// Cheap handle for sending; the client task runs until all handles drop.
#[derive(Clone)]
pub struct Handle {
    tx: mpsc::Sender<SendRequest>,
}

impl Handle {
    pub async fn send_channel_text(&self, channel_idx: u8, text: &str) -> Result<()> {
        let (done, rx) = oneshot::channel();
        self.tx
            .send(SendRequest {
                channel_idx,
                text: text.to_owned(),
                done,
            })
            .await
            .map_err(|_| anyhow::anyhow!("meshcore client stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("meshcore client dropped the request"))?
    }
}

/// Start the client. Channels get slots 0, 1, ... in the given order.
pub fn spawn(addr: String, channels: Vec<ChannelSpec>) -> (Handle, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(16);
    let (ev_tx, ev_rx) = mpsc::channel(64);
    tokio::spawn(run(addr, channels, rx, ev_tx));
    (Handle { tx }, ev_rx)
}

async fn run(
    addr: String,
    channels: Vec<ChannelSpec>,
    mut requests: mpsc::Receiver<SendRequest>,
    events: mpsc::Sender<Event>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let reason = match Conn::open(&addr).await {
            Ok(mut conn) => match conn.session(&channels, &mut requests, &events).await {
                Ok(Stop::HandlesDropped) => return,
                Err(e) => {
                    // A completed handshake resets the backoff.
                    if conn.connected {
                        backoff = Duration::from_secs(1);
                    }
                    format!("{e:#}")
                }
            },
            Err(e) => format!("{e:#}"),
        };
        warn!(%addr, reason, "meshcore companion disconnected");
        if events.send(Event::Disconnected { reason }).await.is_err() {
            return;
        }
        // Fail sends that arrive while we're down instead of queueing them.
        let sleep = tokio::time::sleep(backoff);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => break,
                r = requests.recv() => match r {
                    Some(r) => { let _ = r.done.send(Err(anyhow::anyhow!("meshcore companion not connected"))); }
                    None => return,
                },
            }
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

enum Stop {
    HandlesDropped,
}

struct Conn {
    stream: TcpStream,
    decoder: frame::Decoder,
    pending: std::collections::VecDeque<Vec<u8>>,
    msg_waiting: bool,
    connected: bool,
}

fn unix_now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as u32)
        .unwrap_or(0)
}

impl Conn {
    async fn open(addr: &str) -> Result<Self> {
        let stream = tokio::time::timeout(REPLY_TIMEOUT, TcpStream::connect(addr))
            .await
            .context("connect timed out")?
            .with_context(|| format!("connecting to {addr}"))?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            decoder: frame::Decoder::default(),
            pending: Default::default(),
            msg_waiting: false,
            connected: false,
        })
    }

    async fn session(
        &mut self,
        channels: &[ChannelSpec],
        requests: &mut mpsc::Receiver<SendRequest>,
        events: &mpsc::Sender<Event>,
    ) -> Result<Stop> {
        let name = match self
            .request(&Command::AppStart {
                app_name: "mesh-bridge".into(),
            })
            .await?
        {
            Frame::SelfInfo { name } => name,
            other => bail!("APP_START answered with {other:?}"),
        };
        let max_channels = match self.request(&Command::DeviceQuery).await? {
            Frame::DeviceInfo { max_channels, .. } => {
                if channels.len() > usize::from(max_channels) {
                    bail!(
                        "{} channels configured but the companion has {max_channels}",
                        channels.len()
                    );
                }
                max_channels
            }
            other => bail!("DEVICE_QUERY answered with {other:?}"),
        };
        for (idx, ch) in channels.iter().enumerate() {
            let cmd = Command::SetChannel {
                idx: idx as u8,
                name: ch.name.clone(),
                secret: ch.secret,
            };
            match self.request(&cmd).await? {
                Frame::Ok => {}
                other => bail!("setting channel {idx} ({}) failed: {other:?}", ch.name),
            }
        }
        // We own every slot: clear leftovers so stale names can't shadow ours.
        for idx in channels.len()..usize::from(max_channels) {
            let idx = idx as u8;
            match self.request(&Command::GetChannel { idx }).await? {
                Frame::ChannelInfo { name, secret, .. }
                    if !name.is_empty() || secret != [0; 16] =>
                {
                    info!(slot = idx, name, "clearing leftover channel slot");
                    match self.request(&Command::ClearChannel { idx }).await? {
                        Frame::Ok => {}
                        other => bail!("clearing channel {idx} failed: {other:?}"),
                    }
                }
                Frame::ChannelInfo { .. } | Frame::Err(_) => {}
                other => bail!("GET_CHANNEL answered with {other:?}"),
            }
        }
        self.connected = true;
        info!(
            name,
            channels = channels.len(),
            "meshcore companion connected"
        );
        if events.send(Event::Connected { name }).await.is_err() {
            return Ok(Stop::HandlesDropped);
        }
        // Anything queued while we were away is backlog. A message arriving
        // during this drain is flagged too: the wire can't tell them apart,
        // and the window is only as long as the drain.
        self.drain(events, true).await?;

        let mut keepalive = tokio::time::interval(KEEPALIVE);
        keepalive.tick().await;
        let mut buf = vec![0u8; 1024];
        loop {
            // Frames that arrived behind a reply.
            while let Some(p) = self.pending.pop_front() {
                self.unsolicited(&p)?;
            }
            if self.msg_waiting {
                self.drain(events, false).await?;
                continue;
            }
            tokio::select! {
                n = self.stream.read(&mut buf) => {
                    let n = n.context("reading from companion")?;
                    if n == 0 {
                        bail!("companion closed the connection");
                    }
                    let frames = self.decoder.push(&buf[..n]);
                    for f in frames {
                        self.unsolicited(&f)?;
                    }
                }
                r = requests.recv() => {
                    let Some(r) = r else { return Ok(Stop::HandlesDropped) };
                    let result = self.send_text(r.channel_idx, &r.text).await;
                    let failed = result.as_ref().err().map(|e| format!("{e:#}"));
                    let _ = r.done.send(result);
                    if let Some(e) = failed {
                        // A refused send is not a broken link; only I/O errors end the session.
                        debug!("send refused: {e}");
                    }
                }
                _ = keepalive.tick() => {
                    // Its CURR_TIME reply is indistinguishable from a heartbeat, so don't wait.
                    self.write(&Command::GetDeviceTime).await?;
                }
            }
        }
    }

    async fn send_text(&mut self, channel_idx: u8, text: &str) -> Result<()> {
        let cmd = Command::SendChannelText {
            idx: channel_idx,
            timestamp: unix_now(),
            text: text.to_owned(),
        };
        match self.request(&cmd).await? {
            Frame::Ok | Frame::Sent => Ok(()),
            Frame::Err(code) => bail!("companion refused the message (error {code})"),
            other => bail!("unexpected reply to send: {other:?}"),
        }
    }

    async fn drain(&mut self, events: &mpsc::Sender<Event>, backlog: bool) -> Result<()> {
        self.msg_waiting = false;
        loop {
            match self.request(&Command::SyncNextMessage).await? {
                Frame::NoMoreMessages => return Ok(()),
                Frame::ChannelMessage(m) => {
                    if events
                        .send(Event::ChannelMessage { msg: m, backlog })
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                }
                Frame::ContactMessage => debug!("ignoring direct message"),
                other => debug!(?other, "ignoring queued frame"),
            }
        }
    }

    fn unsolicited(&mut self, payload: &[u8]) -> Result<()> {
        match Frame::decode(payload)? {
            Frame::MsgWaiting => self.msg_waiting = true,
            Frame::CurrTime | Frame::Push(_) => {}
            other => warn!(?other, "unexpected frame with no request outstanding"),
        }
        Ok(())
    }

    async fn write(&mut self, cmd: &Command) -> Result<()> {
        self.stream
            .write_all(&frame::encode(&cmd.encode()?))
            .await
            .context("writing to companion")
    }

    /// Send a command and wait for its reply, handling pushes on the way.
    async fn request(&mut self, cmd: &Command) -> Result<Frame> {
        self.write(cmd).await?;
        let deadline = tokio::time::Instant::now() + REPLY_TIMEOUT;
        let mut buf = vec![0u8; 1024];
        loop {
            while let Some(p) = self.pending.pop_front() {
                let f = Frame::decode(&p)?;
                if f.is_unsolicited() {
                    if f == Frame::MsgWaiting {
                        self.msg_waiting = true;
                    }
                    continue;
                }
                return Ok(f);
            }
            let n = tokio::time::timeout_at(deadline, self.stream.read(&mut buf))
                .await
                .with_context(|| format!("no reply to {cmd:?}"))?
                .context("reading from companion")?;
            if n == 0 {
                bail!("companion closed the connection");
            }
            let frames = self.decoder.push(&buf[..n]);
            self.pending.extend(frames);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::net::TcpListener;

    use super::*;

    /// What the fake companion has seen, and what it should hand out.
    #[derive(Default)]
    struct Fake {
        channels: Vec<(u8, String)>,
        sent: Vec<(u8, String)>,
        cleared: Vec<u8>,
        queue: Vec<Vec<u8>>,
        connections: usize,
    }

    fn reply(code: &[u8]) -> Vec<u8> {
        let mut f = vec![frame::FROM_COMPANION];
        f.extend_from_slice(&(code.len() as u16).to_le_bytes());
        f.extend_from_slice(code);
        f
    }

    fn channel_frame(idx: u8, text: &str) -> Vec<u8> {
        let mut f = vec![17, 20, 0, 0, idx, 1, 0];
        f.extend_from_slice(&5u32.to_le_bytes());
        f.extend_from_slice(text.as_bytes());
        f
    }

    /// A companion that serves one connection at a time. `kick` closes the
    /// current one; `push` queues a message and announces it.
    async fn fake_companion(
        state: Arc<Mutex<Fake>>,
        mut push: mpsc::Receiver<Option<String>>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = listener.accept().await.unwrap();
                state.lock().unwrap().connections += 1;
                let mut buf = vec![0u8; 512];
                let mut acc = Vec::new();
                loop {
                    tokio::select! {
                        n = s.read(&mut buf) => {
                            let n = n.unwrap();
                            if n == 0 { break; }
                            acc.extend_from_slice(&buf[..n]);
                            while acc.len() >= 3 && acc.len() >= 3 + u16::from_le_bytes([acc[1], acc[2]]) as usize {
                                let len = u16::from_le_bytes([acc[1], acc[2]]) as usize;
                                let p: Vec<u8> = acc[3..3 + len].to_vec();
                                acc.drain(..3 + len);
                                let out = {
                                    let mut st = state.lock().unwrap();
                                    match p[0] {
                                        1 => {
                                            let mut si = vec![5, 1, 22, 22];
                                            si.extend_from_slice(&[0; 54]);
                                            si.extend_from_slice(b"MT");
                                            // A heartbeat sneaks in ahead of the reply.
                                            [reply(&[9, 0, 0, 0, 0]), reply(&si)].concat()
                                        }
                                        22 => reply(&[13, 9, 175, 40]),
                                        32 => {
                                            let name = String::from_utf8_lossy(&p[2..34]).trim_end_matches('\0').to_string();
                                            if name.is_empty() { st.cleared.push(p[1]); }
                                            st.channels.push((p[1], name));
                                            reply(&[0])
                                        }
                                        3 => {
                                            st.sent.push((p[2], String::from_utf8_lossy(&p[7..]).into()));
                                            reply(&[0])
                                        }
                                        10 => match st.queue.is_empty() {
                                            true => reply(&[10]),
                                            false => reply(&st.queue.remove(0)),
                                        },
                                        5 => reply(&[9, 1, 2, 3, 4]),
                                        31 => {
                                            let mut f = vec![18, p[1]];
                                            let mut name = [0u8; 32];
                                            if p[1] == 3 { name[..5].copy_from_slice(b"Stale"); }
                                            f.extend_from_slice(&name);
                                            f.extend_from_slice(&[0; 16]);
                                            reply(&f)
                                        }
                                        _ => reply(&[1, 1]),
                                    }
                                };
                                s.write_all(&out).await.unwrap();
                            }
                        }
                        cmd = push.recv() => match cmd {
                            Some(Some(text)) => {
                                state.lock().unwrap().queue.push(channel_frame(1, &text));
                                s.write_all(&reply(&[0x83])).await.unwrap();
                            }
                            Some(None) | None => break, // kick
                        },
                    }
                }
            }
        });
        addr
    }

    fn specs() -> Vec<ChannelSpec> {
        vec![
            ChannelSpec {
                name: "Public".into(),
                secret: super::super::proto::PUBLIC_SECRET,
            },
            ChannelSpec {
                name: "Bridge".into(),
                secret: [7; 16],
            },
        ]
    }

    async fn next(ev: &mut mpsc::Receiver<Event>) -> Event {
        tokio::time::timeout(Duration::from_secs(5), ev.recv())
            .await
            .expect("event timeout")
            .unwrap()
    }

    #[tokio::test]
    async fn handshake_drain_send_and_reconnect() {
        let state = Arc::new(Mutex::new(Fake::default()));
        state
            .lock()
            .unwrap()
            .queue
            .push(channel_frame(1, "Early: queued before connect"));
        let (push, push_rx) = mpsc::channel(4);
        let addr = fake_companion(state.clone(), push_rx).await;
        let (handle, mut ev) = spawn(addr, specs());

        assert_eq!(next(&mut ev).await, Event::Connected { name: "MT".into() });
        assert_eq!(
            state.lock().unwrap().cleared,
            vec![3],
            "only the stale slot is cleared"
        );
        state.lock().unwrap().channels.retain(|c| !c.1.is_empty());
        assert_eq!(
            state.lock().unwrap().channels,
            vec![(0, "Public".to_string()), (1, "Bridge".to_string())]
        );
        let Event::ChannelMessage { msg: m, backlog } = next(&mut ev).await else {
            panic!()
        };
        assert_eq!(
            (m.channel_idx, m.text.as_str(), m.snr_db, backlog),
            (1, "Early: queued before connect", Some(5.0), true)
        );

        // Sends are served after the connect-time drain, so this also
        // orders the live push below after the backlog.
        handle.send_channel_text(1, "Bob: hello").await.unwrap();
        assert_eq!(
            state.lock().unwrap().sent,
            vec![(1, "Bob: hello".to_string())]
        );

        push.send(Some("Alice: hi".into())).await.unwrap();
        let Event::ChannelMessage { msg: m, backlog } = next(&mut ev).await else {
            panic!()
        };
        assert_eq!((m.text.as_str(), backlog), ("Alice: hi", false));

        push.send(None).await.unwrap();
        assert!(matches!(next(&mut ev).await, Event::Disconnected { .. }));
        assert!(handle.send_channel_text(1, "while down").await.is_err());
        assert_eq!(next(&mut ev).await, Event::Connected { name: "MT".into() });
        assert_eq!(state.lock().unwrap().connections, 2);
        state.lock().unwrap().channels.retain(|c| !c.1.is_empty());
        assert_eq!(
            state.lock().unwrap().channels.len(),
            4,
            "channels set again on reconnect"
        );
    }
}
