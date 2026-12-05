//! The subset of the Meshtastic client API protobufs mesh-bridge needs,
//! hand-written as prost messages. Field numbers from meshtastic/protobufs
//! (`mesh.proto`, `channel.proto`, commit 1a7bec1); unknown fields and
//! oneof variants are skipped on decode.
//!
//! `ChannelSettings.psk` is deliberately absent so channel keys from the
//! config dump are never decoded, stored or logged.

pub const TEXT_MESSAGE_APP: i32 = 1;
pub const BROADCAST: u32 = 0xffff_ffff;

#[derive(Clone, PartialEq, prost::Message)]
pub struct ToRadio {
    #[prost(oneof = "to_radio::Payload", tags = "1, 3, 4, 7")]
    pub payload: Option<to_radio::Payload>,
}

pub mod to_radio {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "1")]
        Packet(super::MeshPacket),
        #[prost(uint32, tag = "3")]
        WantConfigId(u32),
        #[prost(bool, tag = "4")]
        Disconnect(bool),
        #[prost(message, tag = "7")]
        Heartbeat(super::Heartbeat),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Heartbeat {
    #[prost(uint32, tag = "1")]
    pub nonce: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct FromRadio {
    #[prost(uint32, tag = "1")]
    pub id: u32,
    #[prost(oneof = "from_radio::Payload", tags = "2, 3, 4, 5, 7, 8, 10")]
    pub payload: Option<from_radio::Payload>,
}

pub mod from_radio {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "2")]
        Packet(super::MeshPacket),
        #[prost(message, tag = "3")]
        MyInfo(super::MyNodeInfo),
        #[prost(message, tag = "4")]
        NodeInfo(super::NodeInfo),
        #[prost(message, tag = "5")]
        Config(super::Config),
        #[prost(uint32, tag = "7")]
        ConfigCompleteId(u32),
        #[prost(bool, tag = "8")]
        Rebooted(bool),
        #[prost(message, tag = "10")]
        Channel(super::Channel),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MeshPacket {
    #[prost(fixed32, tag = "1")]
    pub from: u32,
    #[prost(fixed32, tag = "2")]
    pub to: u32,
    /// Channel index (decoded packets on the client API).
    #[prost(uint32, tag = "3")]
    pub channel: u32,
    #[prost(oneof = "mesh_packet::Payload", tags = "4, 5")]
    pub payload: Option<mesh_packet::Payload>,
    #[prost(fixed32, tag = "6")]
    pub id: u32,
    /// Unix time meshtasticd received it (set when it has a clock).
    #[prost(fixed32, optional, tag = "7")]
    pub rx_time: Option<u32>,
    #[prost(float, tag = "8")]
    pub rx_snr: f32,
    #[prost(uint32, tag = "9")]
    pub hop_limit: u32,
    #[prost(bool, tag = "10")]
    pub want_ack: bool,
    #[prost(bool, tag = "14")]
    pub via_mqtt: bool,
    #[prost(uint32, tag = "15")]
    pub hop_start: u32,
}

pub mod mesh_packet {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "4")]
        Decoded(super::Data),
        #[prost(bytes = "vec", tag = "5")]
        Encrypted(Vec<u8>),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Data {
    #[prost(int32, tag = "1")]
    pub portnum: i32,
    #[prost(bytes = "vec", tag = "2")]
    pub payload: Vec<u8>,
    #[prost(uint32, optional, tag = "9")]
    pub bitfield: Option<u32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MyNodeInfo {
    #[prost(uint32, tag = "1")]
    pub my_node_num: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NodeInfo {
    #[prost(uint32, tag = "1")]
    pub num: u32,
    #[prost(message, optional, tag = "2")]
    pub user: Option<User>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct User {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub long_name: String,
    #[prost(string, tag = "3")]
    pub short_name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Channel {
    #[prost(int32, tag = "1")]
    pub index: i32,
    #[prost(message, optional, tag = "2")]
    pub settings: Option<ChannelSettings>,
    /// 0 disabled, 1 primary, 2 secondary.
    #[prost(int32, tag = "3")]
    pub role: i32,
}

/// Device config; only the LoRa section is decoded.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Config {
    #[prost(oneof = "config::Payload", tags = "6")]
    pub payload: Option<config::Payload>,
}

pub mod config {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "6")]
        Lora(super::LoRaConfig),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LoRaConfig {
    #[prost(uint32, tag = "8")]
    pub hop_limit: u32,
}

pub const ROLE_DISABLED: i32 = 0;
pub const ROLE_PRIMARY: i32 = 1;

#[derive(Clone, PartialEq, prost::Message)]
pub struct ChannelSettings {
    #[prost(string, tag = "3")]
    pub name: String,
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    // Vectors from the official python bindings (meshtastic.protobuf).
    #[test]
    fn encodes_like_python() {
        let text = ToRadio {
            payload: Some(to_radio::Payload::Packet(MeshPacket {
                to: BROADCAST,
                channel: 2,
                id: 0x0102_0304,
                payload: Some(mesh_packet::Payload::Decoded(Data {
                    portnum: TEXT_MESSAGE_APP,
                    payload: b"hi".to_vec(),
                    bitfield: None,
                })),
                ..Default::default()
            })),
        };
        assert_eq!(
            text.encode_to_vec(),
            unhex("0a1415ffffffff180222060801120268693504030201")
        );
        let want = ToRadio {
            payload: Some(to_radio::Payload::WantConfigId(42)),
        };
        assert_eq!(want.encode_to_vec(), unhex("182a"));
        let hb = ToRadio {
            payload: Some(to_radio::Payload::Heartbeat(Heartbeat { nonce: 7 })),
        };
        assert_eq!(hb.encode_to_vec(), unhex("3a020807"));
    }

    fn payload(hex: &str) -> from_radio::Payload {
        FromRadio::decode(unhex(hex).as_slice())
            .unwrap()
            .payload
            .unwrap()
    }

    #[test]
    fn decodes_python_vectors() {
        let from_radio::Payload::Packet(p) = payload(
            "0805122a0d4d3c2b1a15ffffffff1801220c0801120668c3a96c6c6f4801350d0c0b0a450000d040480270017803",
        ) else {
            panic!()
        };
        assert_eq!(
            (p.from, p.to, p.channel, p.id),
            (0x1a2b_3c4d, BROADCAST, 1, 0x0a0b_0c0d)
        );
        assert_eq!(
            (p.rx_snr, p.hop_limit, p.hop_start, p.via_mqtt),
            (6.5, 2, 3, true)
        );
        let Some(mesh_packet::Payload::Decoded(d)) = p.payload else {
            panic!()
        };
        assert_eq!(
            (d.portnum, d.payload.as_slice(), d.bitfield),
            (1, "héllo".as_bytes(), Some(1))
        );

        assert_eq!(
            payload("1a08088bf5bdf3054003"),
            from_radio::Payload::MyInfo(MyNodeInfo {
                my_node_num: 0x5e6f_7a8b
            })
        );
        let from_radio::Payload::NodeInfo(n) = payload(
            "222508cdf8acd10112180a092131613262336334641205416c6963651a02414c2809250000a040",
        ) else {
            panic!()
        };
        let u = n.user.unwrap();
        assert_eq!(
            (
                n.num,
                u.id.as_str(),
                u.long_name.as_str(),
                u.short_name.as_str()
            ),
            (0x1a2b_3c4d, "!1a2b3c4d", "Alice", "AL")
        );
        assert_eq!(payload("382a"), from_radio::Payload::ConfigCompleteId(42));
    }

    #[test]
    fn channel_psk_is_never_decoded() {
        let hex = "52220803121c1210000102030405060708090a0b0c0d0e0f1a0642726964676528011802";
        let from_radio::Payload::Channel(c) = payload(hex) else {
            panic!()
        };
        assert_eq!(
            (c.index, c.role, c.settings.as_ref().unwrap().name.as_str()),
            (3, 2, "Bridge")
        );
        // Re-encoding drops the key: it was skipped, not kept as unknown bytes.
        assert!(!c.encode_to_vec().windows(4).any(|w| w == [0, 1, 2, 3]));
    }

    #[test]
    fn decodes_rx_time() {
        let p = MeshPacket::decode(unhex("35010000003d40c33369").as_slice()).unwrap();
        assert_eq!((p.id, p.rx_time), (1, Some(1_765_000_000)));
    }

    #[test]
    fn decodes_lora_hop_limit_and_skips_other_config() {
        // config.lora {use_preset, region US, hop_limit 5}
        assert_eq!(
            payload("2a083206080138014005"),
            from_radio::Payload::Config(Config {
                payload: Some(config::Payload::Lora(LoRaConfig { hop_limit: 5 })),
            })
        );
        // config.device {} decodes to a Config with no section we know.
        assert_eq!(
            payload("2a020a00"),
            from_radio::Payload::Config(Config { payload: None })
        );
    }

    #[test]
    fn skips_unknown_oneof_variants() {
        // FromRadio{id: 9, metadata: {}} (field 13 is not in our subset).
        let f = FromRadio::decode(unhex("08096a00").as_slice()).unwrap();
        assert_eq!((f.id, f.payload), (9, None));
    }
}
