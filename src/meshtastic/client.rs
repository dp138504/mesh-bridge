//! Client for meshtasticd's TCP API (the one the `meshtastic` CLI uses).

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use prost::Message;
use rand::RngExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use super::frame;
use super::proto::{
    config, from_radio, mesh_packet, to_radio, Config, Data, FromRadio, Heartbeat, MeshPacket,
    ToRadio, BROADCAST, ROLE_DISABLED, ROLE_PRIMARY, TEXT_MESSAGE_APP,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The config dump includes the whole node DB.
const CONFIG_TIMEOUT: Duration = Duration::from_secs(60);
const HEARTBEAT: Duration = Duration::from_secs(60);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Used if the config dump has no LoRa hop limit (firmware default).
const DEFAULT_HOP_LIMIT: u32 = 3;
/// Largest text payload meshtasticd accepts in one packet.
pub const MAX_TEXT: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelInfo {
    pub index: u8,
    /// Empty for an unnamed primary channel (it then uses the preset name).
    pub name: String,
    pub primary: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TextMessage {
    pub from: u32,
    pub to: u32,
    pub channel: u8,
    pub text: String,
    pub long_name: Option<String>,
    pub short_name: Option<String>,
    pub via_mqtt: bool,
    pub rx_snr: f32,
    /// When meshtasticd received it; replayed backlog is old.
    pub rx_time: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Connected {
        my_node: u32,
        channels: Vec<ChannelInfo>,
    },
    Disconnected {
        reason: String,
    },
    Text(TextMessage),
}

struct SendRequest {
    channel: u8,
    text: String,
    done: oneshot::Sender<Result<()>>,
}

#[derive(Clone)]
pub struct Handle {
    tx: mpsc::Sender<SendRequest>,
}

impl Handle {
    /// Broadcast `text` on channel index `channel`.
    pub async fn send_text(&self, channel: u8, text: &str) -> Result<()> {
        anyhow::ensure!(
            text.len() <= MAX_TEXT,
            "text of {} bytes exceeds {MAX_TEXT}",
            text.len()
        );
        let (done, rx) = oneshot::channel();
        self.tx
            .send(SendRequest {
                channel,
                text: text.to_owned(),
                done,
            })
            .await
            .map_err(|_| anyhow::anyhow!("meshtastic client stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("meshtastic client dropped the request"))?
    }
}

pub fn spawn(addr: String) -> (Handle, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(16);
    let (ev_tx, ev_rx) = mpsc::channel(64);
    tokio::spawn(run(addr, rx, ev_tx));
    (Handle { tx }, ev_rx)
}

async fn run(addr: String, mut requests: mpsc::Receiver<SendRequest>, events: mpsc::Sender<Event>) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut session = Session::default();
        let reason = match session.run(&addr, &mut requests, &events).await {
            Ok(()) => return, // all handles dropped
            Err(e) => {
                if session.configured {
                    backoff = Duration::from_secs(1);
                }
                format!("{e:#}")
            }
        };
        warn!(%addr, reason, "meshtasticd disconnected");
        if events.send(Event::Disconnected { reason }).await.is_err() {
            return;
        }
        let sleep = tokio::time::sleep(backoff);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => break,
                r = requests.recv() => match r {
                    Some(r) => { let _ = r.done.send(Err(anyhow::anyhow!("meshtasticd not connected"))); }
                    None => return,
                },
            }
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

#[derive(Default)]
struct Session {
    configured: bool,
    my_node: u32,
    names: HashMap<u32, (String, String)>,
    channels: Vec<ChannelInfo>,
    /// From the LoRa config; meshtasticd does not fill in a zero hop limit.
    hop_limit: Option<u32>,
}

async fn write(stream: &mut TcpStream, msg: &ToRadio) -> Result<()> {
    stream
        .write_all(&frame::encode(&msg.encode_to_vec()))
        .await
        .context("writing to meshtasticd")
}

impl Session {
    async fn run(
        &mut self,
        addr: &str,
        requests: &mut mpsc::Receiver<SendRequest>,
        events: &mpsc::Sender<Event>,
    ) -> Result<()> {
        let mut stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .context("connect timed out")?
            .with_context(|| format!("connecting to {addr}"))?;
        stream.set_nodelay(true)?;
        let nonce: u32 = rand::rng().random_range(1..u32::MAX);
        write(
            &mut stream,
            &ToRadio {
                payload: Some(to_radio::Payload::WantConfigId(nonce)),
            },
        )
        .await?;

        let mut decoder = frame::Decoder::default();
        let mut buf = vec![0u8; 2048];
        let config_deadline = tokio::time::Instant::now() + CONFIG_TIMEOUT;
        let mut heartbeat = tokio::time::interval(HEARTBEAT);
        heartbeat.tick().await;
        loop {
            // The deadline only applies until the config dump completes.
            let read_deadline = if self.configured {
                tokio::time::Instant::now() + Duration::from_secs(86_400)
            } else {
                config_deadline
            };
            tokio::select! {
                n = tokio::time::timeout_at(read_deadline, stream.read(&mut buf)) => {
                    let n = n.context("no config_complete from meshtasticd")?.context("reading from meshtasticd")?;
                    if n == 0 { bail!("meshtasticd closed the connection"); }
                    for p in decoder.push(&buf[..n]) {
                        self.handle(&p, nonce, events).await?;
                    }
                }
                r = requests.recv(), if self.configured => {
                    let Some(r) = r else { return Ok(()) };
                    let result = write(&mut stream, &text_packet(r.channel, &r.text, self.hop_limit.unwrap_or(DEFAULT_HOP_LIMIT))).await;
                    let failed = result.is_err();
                    let _ = r.done.send(result);
                    if failed {
                        bail!("write failed");
                    }
                }
                _ = heartbeat.tick() => {
                    let nonce = rand::rng().random_range(0..u32::MAX);
                    write(&mut stream, &ToRadio { payload: Some(to_radio::Payload::Heartbeat(Heartbeat { nonce })) }).await?;
                }
            }
        }
    }

    async fn handle(
        &mut self,
        payload: &[u8],
        nonce: u32,
        events: &mpsc::Sender<Event>,
    ) -> Result<()> {
        let msg = match FromRadio::decode(payload) {
            Ok(m) => m,
            Err(e) => {
                debug!("undecodable FromRadio: {e}");
                return Ok(());
            }
        };
        match msg.payload {
            Some(from_radio::Payload::MyInfo(m)) => self.my_node = m.my_node_num,
            Some(from_radio::Payload::Config(Config {
                payload: Some(config::Payload::Lora(l)),
            })) if l.hop_limit > 0 => self.hop_limit = Some(l.hop_limit),
            Some(from_radio::Payload::NodeInfo(n)) => {
                if let Some(u) = n.user {
                    self.names.insert(n.num, (u.long_name, u.short_name));
                }
            }
            Some(from_radio::Payload::Channel(c)) => {
                if c.role != ROLE_DISABLED {
                    let name = c.settings.map(|s| s.name).unwrap_or_default();
                    self.channels.retain(|x| i32::from(x.index) != c.index);
                    self.channels.push(ChannelInfo {
                        index: u8::try_from(c.index).unwrap_or(0),
                        name,
                        primary: c.role == ROLE_PRIMARY,
                    });
                    self.channels.sort_by_key(|x| x.index);
                }
            }
            Some(from_radio::Payload::ConfigCompleteId(id)) if id == nonce && !self.configured => {
                self.configured = true;
                info!(
                    node = format!("!{:08x}", self.my_node),
                    nodes = self.names.len(),
                    channels = ?self.channels.iter().map(|c| (c.index, c.name.as_str())).collect::<Vec<_>>(),
                    "meshtasticd connected"
                );
                let ev = Event::Connected {
                    my_node: self.my_node,
                    channels: self.channels.clone(),
                };
                if events.send(ev).await.is_err() {
                    bail!("event receiver gone");
                }
            }
            Some(from_radio::Payload::Rebooted(_)) => bail!("meshtasticd rebooted"),
            Some(from_radio::Payload::Packet(p)) if self.configured => {
                if let Some(t) = self.text(p) {
                    if events.send(Event::Text(t)).await.is_err() {
                        bail!("event receiver gone");
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn text(&self, p: MeshPacket) -> Option<TextMessage> {
        let Some(mesh_packet::Payload::Decoded(d)) = p.payload else {
            return None;
        };
        if d.portnum != TEXT_MESSAGE_APP {
            return None;
        }
        let names = self.names.get(&p.from);
        Some(TextMessage {
            from: p.from,
            to: p.to,
            channel: u8::try_from(p.channel).unwrap_or(u8::MAX),
            text: String::from_utf8_lossy(&d.payload).into_owned(),
            long_name: names.map(|n| n.0.clone()).filter(|s| !s.is_empty()),
            short_name: names.map(|n| n.1.clone()).filter(|s| !s.is_empty()),
            via_mqtt: p.via_mqtt,
            rx_snr: p.rx_snr,
            rx_time: p.rx_time,
        })
    }
}

fn text_packet(channel: u8, text: &str, hop_limit: u32) -> ToRadio {
    ToRadio {
        payload: Some(to_radio::Payload::Packet(MeshPacket {
            to: BROADCAST,
            channel: channel.into(),
            id: rand::rng().random_range(1..u32::MAX),
            hop_limit,
            payload: Some(mesh_packet::Payload::Decoded(Data {
                portnum: TEXT_MESSAGE_APP,
                payload: text.as_bytes().to_vec(),
                bitfield: None,
            })),
            ..Default::default()
        })),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::net::TcpListener;

    use super::super::proto::{Channel, ChannelSettings, MyNodeInfo, NodeInfo, User};
    use super::*;

    fn from(p: from_radio::Payload) -> Vec<u8> {
        frame::encode(
            &FromRadio {
                id: 0,
                payload: Some(p),
            }
            .encode_to_vec(),
        )
    }

    fn chan(index: i32, name: &str, role: i32) -> Vec<u8> {
        from(from_radio::Payload::Channel(Channel {
            index,
            settings: Some(ChannelSettings { name: name.into() }),
            role,
        }))
    }

    fn text_from(node: u32, channel: u32, text: &str) -> Vec<u8> {
        from(from_radio::Payload::Packet(MeshPacket {
            from: node,
            to: BROADCAST,
            channel,
            rx_snr: 4.5,
            payload: Some(mesh_packet::Payload::Decoded(Data {
                portnum: TEXT_MESSAGE_APP,
                payload: text.as_bytes().to_vec(),
                bitfield: None,
            })),
            ..Default::default()
        }))
    }

    /// A meshtasticd that answers want_config with a small dump, then
    /// writes whatever the test pushes and records what the client sends.
    async fn fake(sent: Arc<Mutex<Vec<ToRadio>>>, mut push: mpsc::Receiver<Vec<u8>>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut dec = frame::Decoder::default();
            let mut buf = vec![0u8; 1024];
            loop {
                tokio::select! {
                    n = s.read(&mut buf) => {
                        let n = n.unwrap();
                        if n == 0 { return; }
                        for p in dec.push(&buf[..n]) {
                            let msg = ToRadio::decode(p.as_slice()).unwrap();
                            if let Some(to_radio::Payload::WantConfigId(id)) = msg.payload {
                                let dump = [
                                    from(from_radio::Payload::MyInfo(MyNodeInfo { my_node_num: 0x5e6f_7a8b })),
                                    // A packet before config completes is ignored.
                                    text_from(0x1234, 0, "too early"),
                                    from(from_radio::Payload::NodeInfo(NodeInfo {
                                        num: 0x1a2b_3c4d,
                                        user: Some(User { id: "!1a2b3c4d".into(), long_name: "Alice".into(), short_name: "AL".into() }),
                                    })),
                                    chan(0, "", 1),
                                    chan(1, "Bridge", 2),
                                    chan(2, "", 0),
                                    from(from_radio::Payload::Config(super::super::proto::Config {
                                        payload: Some(config::Payload::Lora(super::super::proto::LoRaConfig { hop_limit: 5 })),
                                    })),
                                    from(from_radio::Payload::ConfigCompleteId(id + 1)), // someone else's dump
                                    from(from_radio::Payload::ConfigCompleteId(id)),
                                ]
                                .concat();
                                s.write_all(&dump).await.unwrap();
                            }
                            sent.lock().unwrap().push(msg);
                        }
                    }
                    p = push.recv() => match p {
                        Some(p) => s.write_all(&p).await.unwrap(),
                        None => return,
                    },
                }
            }
        });
        addr
    }

    async fn next(ev: &mut mpsc::Receiver<Event>) -> Event {
        tokio::time::timeout(Duration::from_secs(5), ev.recv())
            .await
            .expect("event timeout")
            .unwrap()
    }

    #[tokio::test]
    async fn config_dump_text_and_send() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let (push, push_rx) = mpsc::channel(4);
        let addr = fake(sent.clone(), push_rx).await;
        let (handle, mut ev) = spawn(addr);

        assert_eq!(
            next(&mut ev).await,
            Event::Connected {
                my_node: 0x5e6f_7a8b,
                channels: vec![
                    ChannelInfo {
                        index: 0,
                        name: String::new(),
                        primary: true
                    },
                    ChannelInfo {
                        index: 1,
                        name: "Bridge".into(),
                        primary: false
                    },
                ],
            }
        );

        push.send(text_from(0x1a2b_3c4d, 1, "hello bridge"))
            .await
            .unwrap();
        let Event::Text(t) = next(&mut ev).await else {
            panic!()
        };
        assert_eq!(
            (t.from, t.channel, t.text.as_str()),
            (0x1a2b_3c4d, 1, "hello bridge")
        );
        assert_eq!(
            (t.long_name.as_deref(), t.short_name.as_deref(), t.rx_snr),
            (Some("Alice"), Some("AL"), 4.5)
        );

        push.send(text_from(0x9999, 0, "stranger")).await.unwrap();
        let Event::Text(t) = next(&mut ev).await else {
            panic!()
        };
        assert_eq!((t.long_name, t.text.as_str()), (None, "stranger"));

        handle.send_text(1, "Alice: hi").await.unwrap();
        assert!(handle
            .send_text(1, &"x".repeat(MAX_TEXT + 1))
            .await
            .is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let sent = sent.lock().unwrap();
        let Some(to_radio::Payload::Packet(p)) = &sent.last().unwrap().payload else {
            panic!()
        };
        let Some(mesh_packet::Payload::Decoded(d)) = &p.payload else {
            panic!()
        };
        assert_eq!(
            (p.to, p.channel, d.portnum, d.payload.as_slice()),
            (BROADCAST, 1, TEXT_MESSAGE_APP, &b"Alice: hi"[..])
        );
        assert_ne!(p.id, 0);
    }
}
