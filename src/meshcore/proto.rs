//! The subset of the MeshCore companion protocol mesh-bridge uses.
//! Codes from MeshCore `docs/companion_protocol.md`; openhop quirks noted inline.

use anyhow::{bail, ensure, Result};

pub const CHANNEL_NAME_LEN: usize = 32;
pub const CHANNEL_SECRET_LEN: usize = 16;

/// The well-known MeshCore "Public" channel key.
pub const PUBLIC_SECRET: [u8; CHANNEL_SECRET_LEN] = [
    0x8b, 0x33, 0x87, 0xe9, 0xc5, 0xcd, 0xea, 0x6a, 0xc9, 0xe5, 0xed, 0xba, 0xa1, 0x15, 0xcd, 0x72,
];

/// Protocol version we ask for; 3+ gets channel frames that carry SNR.
pub const APP_TARGET_VER: u8 = 3;

mod cmd {
    pub const APP_START: u8 = 1;
    pub const SEND_CHANNEL_TXT_MSG: u8 = 3;
    pub const GET_DEVICE_TIME: u8 = 5;
    pub const SYNC_NEXT_MESSAGE: u8 = 10;
    pub const DEVICE_QUERY: u8 = 22;
    pub const GET_CHANNEL: u8 = 31;
    pub const SET_CHANNEL: u8 = 32;
}

mod resp {
    pub const OK: u8 = 0;
    pub const ERR: u8 = 1;
    pub const SELF_INFO: u8 = 5;
    pub const SENT: u8 = 6;
    pub const CONTACT_MSG_RECV: u8 = 7;
    pub const CHANNEL_MSG_RECV: u8 = 8;
    pub const CURR_TIME: u8 = 9;
    pub const NO_MORE_MESSAGES: u8 = 10;
    pub const DEVICE_INFO: u8 = 13;
    pub const CONTACT_MSG_RECV_V3: u8 = 16;
    pub const CHANNEL_MSG_RECV_V3: u8 = 17;
    pub const CHANNEL_INFO: u8 = 18;
    pub const MSG_WAITING: u8 = 0x83;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    AppStart {
        app_name: String,
    },
    DeviceQuery,
    SetChannel {
        idx: u8,
        name: String,
        secret: [u8; CHANNEL_SECRET_LEN],
    },
    /// Empty name and zero secret: how an unused slot looks.
    ClearChannel {
        idx: u8,
    },
    GetChannel {
        idx: u8,
    },
    SendChannelText {
        idx: u8,
        timestamp: u32,
        text: String,
    },
    SyncNextMessage,
    GetDeviceTime,
}

impl Command {
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(match self {
            // Firmware wants >= 7 bytes after the code: app version, 6 reserved, name.
            Command::AppStart { app_name } => {
                let mut p = vec![cmd::APP_START, APP_TARGET_VER, 0, 0, 0, 0, 0, 0];
                p.extend_from_slice(app_name.as_bytes());
                p
            }
            Command::DeviceQuery => vec![cmd::DEVICE_QUERY, APP_TARGET_VER],
            Command::SetChannel { idx, name, secret } => {
                let n = name.as_bytes();
                ensure!(
                    !n.is_empty() && n.len() < CHANNEL_NAME_LEN,
                    "channel name {name:?} must be 1-{} bytes",
                    CHANNEL_NAME_LEN - 1
                );
                let mut p = vec![cmd::SET_CHANNEL, *idx];
                let mut padded = [0u8; CHANNEL_NAME_LEN];
                padded[..n.len()].copy_from_slice(n);
                p.extend_from_slice(&padded);
                p.extend_from_slice(secret);
                p
            }
            Command::ClearChannel { idx } => {
                let mut p = vec![cmd::SET_CHANNEL, *idx];
                p.extend_from_slice(&[0; CHANNEL_NAME_LEN + CHANNEL_SECRET_LEN]);
                p
            }
            Command::GetChannel { idx } => vec![cmd::GET_CHANNEL, *idx],
            Command::SendChannelText {
                idx,
                timestamp,
                text,
            } => {
                let mut p = vec![cmd::SEND_CHANNEL_TXT_MSG, 0, *idx];
                p.extend_from_slice(&timestamp.to_le_bytes());
                p.extend_from_slice(text.as_bytes());
                ensure!(
                    p.len() <= super::frame::MAX_CLIENT_PAYLOAD,
                    "channel text of {} bytes is too long",
                    text.len()
                );
                p
            }
            Command::SyncNextMessage => vec![cmd::SYNC_NEXT_MESSAGE],
            Command::GetDeviceTime => vec![cmd::GET_DEVICE_TIME],
        })
    }
}

/// A channel text message as the companion delivers it (`"Sender: text"`).
#[derive(Debug, Clone, PartialEq)]
pub struct ChannelMessage {
    pub channel_idx: u8,
    /// Only V3 frames carry SNR.
    pub snr_db: Option<f32>,
    pub path_len: u8,
    pub txt_type: u8,
    pub timestamp: u32,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Ok,
    /// openhop answers sends with OK; stock firmware with SENT.
    Sent,
    Err(u8),
    SelfInfo {
        name: String,
    },
    DeviceInfo {
        fw_ver: u8,
        max_channels: u8,
    },
    ChannelInfo {
        idx: u8,
        name: String,
        secret: [u8; CHANNEL_SECRET_LEN],
    },
    ChannelMessage(ChannelMessage),
    /// A direct message; mesh-bridge never relays these.
    ContactMessage,
    NoMoreMessages,
    /// Reply to GET_DEVICE_TIME, and also the companion's idle heartbeat.
    CurrTime,
    MsgWaiting,
    /// Other unsolicited pushes (0x80+): adverts, RX logs, ...
    Push(u8),
    Other(u8),
}

impl Frame {
    /// Unsolicited frames are never the answer to a command.
    pub fn is_unsolicited(&self) -> bool {
        matches!(self, Frame::CurrTime | Frame::MsgWaiting | Frame::Push(_))
    }

    pub fn decode(p: &[u8]) -> Result<Frame> {
        let Some((&code, d)) = p.split_first() else {
            bail!("empty frame");
        };
        Ok(match code {
            resp::OK => Frame::Ok,
            resp::SENT => Frame::Sent,
            resp::ERR => Frame::Err(d.first().copied().unwrap_or(0)),
            resp::SELF_INFO => {
                // type, tx, max_tx, pubkey 32, lat 4, lon 4, 4 flag bytes, freq 4, bw 4, sf, cr, name
                const NAME_AT: usize = 3 + 32 + 8 + 4 + 8 + 2;
                let name = d.get(NAME_AT..).unwrap_or_default();
                Frame::SelfInfo {
                    name: String::from_utf8_lossy(name).trim_end_matches('\0').into(),
                }
            }
            resp::CHANNEL_INFO => {
                ensure!(
                    d.len() >= 1 + CHANNEL_NAME_LEN + CHANNEL_SECRET_LEN,
                    "short CHANNEL_INFO"
                );
                let mut secret = [0u8; CHANNEL_SECRET_LEN];
                secret.copy_from_slice(
                    &d[1 + CHANNEL_NAME_LEN..1 + CHANNEL_NAME_LEN + CHANNEL_SECRET_LEN],
                );
                Frame::ChannelInfo {
                    idx: d[0],
                    name: text(&d[1..1 + CHANNEL_NAME_LEN]),
                    secret,
                }
            }
            resp::DEVICE_INFO => {
                ensure!(d.len() >= 3, "short DEVICE_INFO");
                Frame::DeviceInfo {
                    fw_ver: d[0],
                    max_channels: d[2],
                }
            }
            resp::CHANNEL_MSG_RECV_V3 => {
                ensure!(d.len() >= 10, "short channel message");
                Frame::ChannelMessage(ChannelMessage {
                    snr_db: Some(f32::from(d[0] as i8) / 4.0),
                    channel_idx: d[3],
                    path_len: d[4],
                    txt_type: d[5],
                    timestamp: u32::from_le_bytes([d[6], d[7], d[8], d[9]]),
                    text: text(&d[10..]),
                })
            }
            resp::CHANNEL_MSG_RECV => {
                ensure!(d.len() >= 7, "short channel message");
                Frame::ChannelMessage(ChannelMessage {
                    snr_db: None,
                    channel_idx: d[0],
                    path_len: d[1],
                    txt_type: d[2],
                    timestamp: u32::from_le_bytes([d[3], d[4], d[5], d[6]]),
                    text: text(&d[7..]),
                })
            }
            resp::CONTACT_MSG_RECV | resp::CONTACT_MSG_RECV_V3 => Frame::ContactMessage,
            resp::NO_MORE_MESSAGES => Frame::NoMoreMessages,
            resp::CURR_TIME => Frame::CurrTime,
            resp::MSG_WAITING => Frame::MsgWaiting,
            c if c >= 0x80 => Frame::Push(c),
            c => Frame::Other(c),
        })
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).trim_end_matches('\0').to_owned()
}

/// Parse a 16-byte channel secret from 32 hex characters.
pub fn parse_secret(hex: &str) -> Result<[u8; CHANNEL_SECRET_LEN]> {
    let hex = hex.trim();
    ensure!(
        hex.len() == CHANNEL_SECRET_LEN * 2,
        "channel secret must be {} hex characters",
        CHANNEL_SECRET_LEN * 2
    );
    let mut out = [0u8; CHANNEL_SECRET_LEN];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
            .map_err(|_| anyhow::anyhow!("channel secret is not hex"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_commands() {
        let app = Command::AppStart {
            app_name: "mb".into(),
        }
        .encode()
        .unwrap();
        assert_eq!(app, [1, 3, 0, 0, 0, 0, 0, 0, b'm', b'b']);
        assert_eq!(Command::DeviceQuery.encode().unwrap(), [22, 3]);
        let set = Command::SetChannel {
            idx: 1,
            name: "Bridge".into(),
            secret: [0xAB; 16],
        }
        .encode()
        .unwrap();
        assert_eq!(set.len(), 2 + 32 + 16);
        assert_eq!(&set[..8], &[32, 1, b'B', b'r', b'i', b'd', b'g', b'e']);
        assert_eq!(set[8..34], [0; 26]);
        assert_eq!(set[34..], [0xAB; 16]);
        let send = Command::SendChannelText {
            idx: 2,
            timestamp: 0x0102_0304,
            text: "hi".into(),
        }
        .encode()
        .unwrap();
        assert_eq!(send, [3, 0, 2, 4, 3, 2, 1, b'h', b'i']);
    }

    #[test]
    fn rejects_oversized_text_and_bad_names() {
        let long = Command::SendChannelText {
            idx: 0,
            timestamp: 0,
            text: "x".repeat(200),
        };
        assert!(long.encode().is_err());
        let bad = Command::SetChannel {
            idx: 0,
            name: "n".repeat(32),
            secret: [0; 16],
        };
        assert!(bad.encode().is_err());
    }

    #[test]
    fn decodes_channel_messages() {
        // V3, as openhop builds it: snr -5.25 dB, channel 1, 2 hops.
        let mut v3 = vec![17, (-21i8) as u8, 0, 0, 1, 2, 0];
        v3.extend_from_slice(&1000u32.to_le_bytes());
        v3.extend_from_slice(b"Alice: hello");
        assert_eq!(
            Frame::decode(&v3).unwrap(),
            Frame::ChannelMessage(ChannelMessage {
                channel_idx: 1,
                snr_db: Some(-5.25),
                path_len: 2,
                txt_type: 0,
                timestamp: 1000,
                text: "Alice: hello".into(),
            })
        );
        let mut legacy = vec![8, 0, 0xFF, 0];
        legacy.extend_from_slice(&7u32.to_le_bytes());
        legacy.extend_from_slice(b"Bob: x\0");
        let Frame::ChannelMessage(m) = Frame::decode(&legacy).unwrap() else {
            panic!()
        };
        assert_eq!(
            (m.channel_idx, m.snr_db, m.text.as_str()),
            (0, None, "Bob: x")
        );
    }

    #[test]
    fn channel_slots() {
        let clear = Command::ClearChannel { idx: 4 }.encode().unwrap();
        assert_eq!(clear.len(), 2 + 32 + 16);
        assert!(clear[..2] == [32, 4] && clear[2..].iter().all(|&b| b == 0));
        assert_eq!(Command::GetChannel { idx: 2 }.encode().unwrap(), [31, 2]);
        let mut info = vec![18, 1];
        let mut name = [0u8; 32];
        name[..6].copy_from_slice(b"Bridge");
        info.extend_from_slice(&name);
        info.extend_from_slice(&[9; 16]);
        assert_eq!(
            Frame::decode(&info).unwrap(),
            Frame::ChannelInfo {
                idx: 1,
                name: "Bridge".into(),
                secret: [9; 16]
            }
        );
    }

    #[test]
    fn classifies_unsolicited_frames() {
        assert!(Frame::decode(&[9, 1, 2, 3, 4]).unwrap().is_unsolicited());
        assert!(Frame::decode(&[0x83]).unwrap().is_unsolicited());
        assert!(Frame::decode(&[0x88, 1]).unwrap().is_unsolicited());
        assert!(!Frame::decode(&[0]).unwrap().is_unsolicited());
        assert_eq!(Frame::decode(&[1, 2]).unwrap(), Frame::Err(2));
    }

    #[test]
    fn decodes_self_info_name() {
        let mut si = vec![5, 1, 22, 22];
        si.extend_from_slice(&[0; 32 + 8 + 4 + 8 + 2]);
        si.extend_from_slice(b"MT");
        assert_eq!(
            Frame::decode(&si).unwrap(),
            Frame::SelfInfo { name: "MT".into() }
        );
    }

    #[test]
    fn parses_secrets() {
        assert_eq!(
            parse_secret("8b3387e9c5cdea6ac9e5edbaa115cd72").unwrap(),
            PUBLIC_SECRET
        );
        assert!(parse_secret("8b33").is_err());
        assert!(parse_secret("zz3387e9c5cdea6ac9e5edbaa115cd72").is_err());
    }
}
