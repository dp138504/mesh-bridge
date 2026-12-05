//! The bridge decision core, without I/O: given a message from one side,
//! decide whether and what to send on the other.

use std::collections::VecDeque;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::{Duration, Instant};

use crate::config::BridgeConfig;
use crate::meshcore::proto::ChannelMessage;
use crate::meshtastic::client::{ChannelInfo, TextMessage, MAX_TEXT as MT_MAX_TEXT};
use crate::meshtastic::proto::BROADCAST;

/// openhop truncates `"<companion name>: <text>"` to this many bytes.
const MC_MAX_LINE: usize = 160;
/// SEND_CHANNEL_TXT_MSG payload limit (176) minus its 7-byte header.
const MC_MAX_FRAME_TEXT: usize = 169;
/// Ignore a repeat of the same message within this window.
const DEDUPE_WINDOW: Duration = Duration::from_secs(60);
/// Remember what we sent this long, to recognise it coming back.
const ECHO_WINDOW: Duration = Duration::from_secs(300);
const ELLIPSIS: &str = "…";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    ToMeshtastic {
        map: usize,
        channel: u8,
        text: String,
    },
    ToMeshCore {
        map: usize,
        slot: u8,
        text: String,
    },
}

/// Why a message was not relayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Skip {
    Unmapped,
    WrongDirection,
    DirectMessage,
    OwnMessage,
    ViaMqtt,
    NotText,
    Empty,
    Stale {
        age_secs: u32,
    },
    Backlog,
    Duplicate,
    Echo,
    RateLimited,
    /// The other side's channel isn't known (not connected / not found).
    NoTarget,
}

impl Skip {
    /// Routine skips are logged quietly; the rest are worth seeing.
    pub fn is_routine(&self) -> bool {
        matches!(
            self,
            Skip::Unmapped | Skip::DirectMessage | Skip::OwnMessage | Skip::NotText | Skip::Empty
        )
    }
}

impl fmt::Display for Skip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Cut `s` to at most `max` bytes on a char boundary, marking the cut.
pub fn truncate_utf8(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max.saturating_sub(ELLIPSIS.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ELLIPSIS}", &s[..end])
}

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    burst: f64,
    per_sec: f64,
    last: Option<Instant>,
}

impl Bucket {
    fn new(burst: u32, per_minute: u32) -> Self {
        Self {
            tokens: f64::from(burst),
            burst: f64::from(burst),
            per_sec: f64::from(per_minute) / 60.0,
            last: None,
        }
    }

    fn take(&mut self, now: Instant) -> bool {
        if let Some(last) = self.last {
            let dt = now.saturating_duration_since(last).as_secs_f64();
            self.tokens = (self.tokens + dt * self.per_sec).min(self.burst);
        }
        self.last = Some(now);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Recently seen keys, expiring after a window.
#[derive(Debug, Default)]
struct Recent {
    items: VecDeque<(u64, Instant)>,
}

impl Recent {
    fn contains(&mut self, key: u64, now: Instant, window: Duration) -> bool {
        while self
            .items
            .front()
            .is_some_and(|(_, t)| now.saturating_duration_since(*t) > window)
        {
            self.items.pop_front();
        }
        self.items.iter().any(|(k, _)| *k == key)
    }

    fn insert(&mut self, key: u64, now: Instant) {
        self.items.push_back((key, now));
    }
}

fn key(parts: impl Hash) -> u64 {
    let mut h = DefaultHasher::new();
    parts.hash(&mut h);
    h.finish()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Dir {
    McToMt,
    MtToMc,
}

pub struct Bridge {
    maps: Vec<BridgeConfig>,
    max_age_secs: u32,
    my_node: Option<u32>,
    /// Resolved meshtasticd channel index per map.
    mt_channel: Vec<Option<u8>>,
    /// Our MeshCore advert name; openhop prefixes it to everything we send.
    mc_name: String,
    seen: Recent,
    sent: Recent,
    buckets: Vec<[Bucket; 2]>,
}

impl Bridge {
    /// `maps` are the enabled bridges; map `i` uses MeshCore slot `i`.
    pub fn new(maps: Vec<BridgeConfig>, max_age_secs: u32) -> Self {
        let buckets = maps
            .iter()
            .map(|m| {
                [
                    Bucket::new(m.rate_burst, m.rate_per_minute),
                    Bucket::new(m.rate_burst, m.rate_per_minute),
                ]
            })
            .collect();
        Self {
            mt_channel: vec![None; maps.len()],
            maps,
            max_age_secs,
            my_node: None,
            mc_name: "MT".into(),
            seen: Recent::default(),
            sent: Recent::default(),
            buckets,
        }
    }

    pub fn map_name(&self, map: usize) -> &str {
        &self.maps[map].name
    }

    /// Resolve channel names; returns problems worth logging.
    pub fn on_mt_connected(&mut self, my_node: u32, channels: &[ChannelInfo]) -> Vec<String> {
        self.my_node = Some(my_node);
        let mut problems = Vec::new();
        for (i, m) in self.maps.iter().enumerate() {
            let want = &m.meshtastic_channel;
            let found = if want.eq_ignore_ascii_case("primary") {
                channels.iter().find(|c| c.primary)
            } else {
                channels.iter().find(|c| &c.name == want)
            };
            self.mt_channel[i] = found.map(|c| c.index);
            if found.is_none() {
                problems.push(format!(
                    "bridge {:?}: meshtasticd has no channel {want:?} (add it with `meshtastic --ch-add {want}`)",
                    m.name
                ));
            }
        }
        problems
    }

    pub fn on_mt_disconnected(&mut self) {
        self.mt_channel.iter_mut().for_each(|c| *c = None);
    }

    pub fn on_mc_connected(&mut self, name: &str) {
        self.mc_name = name.to_owned();
    }

    fn mc_text_limit(&self) -> usize {
        MC_MAX_LINE
            .saturating_sub(self.mc_name.len() + 2)
            .min(MC_MAX_FRAME_TEXT)
    }

    fn admit(
        &mut self,
        map: usize,
        dir: Dir,
        sender: impl Hash,
        text: &str,
        now: Instant,
    ) -> Result<(), Skip> {
        let k = key((map, dir, sender, text));
        if self.seen.contains(k, now, DEDUPE_WINDOW) {
            return Err(Skip::Duplicate);
        }
        self.seen.insert(k, now);
        let b = match dir {
            Dir::McToMt => 0,
            Dir::MtToMc => 1,
        };
        if !self.buckets[map][b].take(now) {
            return Err(Skip::RateLimited);
        }
        Ok(())
    }

    pub fn on_mt_text(
        &mut self,
        t: &TextMessage,
        now: Instant,
        unix_now: u32,
    ) -> Result<Action, Skip> {
        if t.to != BROADCAST {
            return Err(Skip::DirectMessage);
        }
        if t.from == 0 || Some(t.from) == self.my_node {
            return Err(Skip::OwnMessage);
        }
        let map = self
            .mt_channel
            .iter()
            .position(|c| *c == Some(t.channel))
            .ok_or(Skip::Unmapped)?;
        let cfg = &self.maps[map];
        if !cfg.direction.mt_to_mc() {
            return Err(Skip::WrongDirection);
        }
        if t.via_mqtt && !cfg.bridge_mqtt {
            return Err(Skip::ViaMqtt);
        }
        if let Some(rx) = t.rx_time {
            let age = unix_now.saturating_sub(rx);
            if age > self.max_age_secs {
                return Err(Skip::Stale { age_secs: age });
            }
        }
        let body = t.text.trim();
        if body.is_empty() {
            return Err(Skip::Empty);
        }
        self.admit(map, Dir::MtToMc, t.from, body, now)?;
        let sender = t
            .long_name
            .clone()
            .or_else(|| t.short_name.clone())
            .unwrap_or_else(|| format!("!{:08x}", t.from));
        let text = truncate_utf8(&format!("{sender}: {body}"), self.mc_text_limit());
        // openhop delivers what we send as "<our name>: <text>".
        self.sent
            .insert(key((map, format!("{}: {text}", self.mc_name))), now);
        Ok(Action::ToMeshCore {
            map,
            slot: map as u8,
            text,
        })
    }

    pub fn on_mc_message(
        &mut self,
        m: &ChannelMessage,
        backlog: bool,
        now: Instant,
    ) -> Result<Action, Skip> {
        let map = usize::from(m.channel_idx);
        if map >= self.maps.len() {
            return Err(Skip::Unmapped);
        }
        if m.txt_type != 0 {
            return Err(Skip::NotText);
        }
        if !self.maps[map].direction.mc_to_mt() {
            return Err(Skip::WrongDirection);
        }
        if backlog {
            return Err(Skip::Backlog);
        }
        let body = m.text.trim();
        if body.is_empty() {
            return Err(Skip::Empty);
        }
        if self.sent.contains(key((map, body)), now, ECHO_WINDOW) {
            return Err(Skip::Echo);
        }
        let channel = self.mt_channel[map].ok_or(Skip::NoTarget)?;
        // MeshCore text already reads "Sender: message".
        self.admit(map, Dir::McToMt, (), body, now)?;
        Ok(Action::ToMeshtastic {
            map,
            channel,
            text: truncate_utf8(body, MT_MAX_TEXT),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    const ME: u32 = 0x5e6f_7a8b;

    fn bridge(extra: &str) -> Bridge {
        let cfg = Config::parse(&format!(
            "[[bridge]]\nname = \"bridge\"\nmeshcore_channel = \"Bridge\"\nmeshcore_secret = \"000102030405060708090a0b0c0d0e0f\"\nmeshtastic_channel = \"Bridge\"\n{extra}\n\
             [[bridge]]\nname = \"public\"\nmeshcore_channel = \"Public\"\nmeshtastic_channel = \"primary\"\nrate_burst = 2\nrate_per_minute = 1\n"
        ))
        .unwrap();
        let mut b = Bridge::new(cfg.enabled(), cfg.max_age_secs);
        let chans = vec![
            ChannelInfo {
                index: 0,
                name: String::new(),
                primary: true,
            },
            ChannelInfo {
                index: 3,
                name: "Bridge".into(),
                primary: false,
            },
        ];
        assert!(b.on_mt_connected(ME, &chans).is_empty());
        b.on_mc_connected("MT");
        b
    }

    fn mt(from: u32, channel: u8, text: &str) -> TextMessage {
        TextMessage {
            from,
            to: BROADCAST,
            channel,
            text: text.into(),
            long_name: Some("Alice Handheld".into()),
            short_name: Some("AL".into()),
            via_mqtt: false,
            rx_snr: 6.0,
            rx_time: Some(1000),
        }
    }

    fn mc(slot: u8, text: &str) -> ChannelMessage {
        ChannelMessage {
            channel_idx: slot,
            snr_db: Some(12.0),
            path_len: 0,
            txt_type: 0,
            timestamp: 5,
            text: text.into(),
        }
    }

    #[test]
    fn relays_both_ways_on_the_right_channels() {
        let mut b = bridge("");
        let t0 = Instant::now();
        assert_eq!(
            b.on_mt_text(&mt(0x1a2b_3c4d, 3, "hi from mt"), t0, 1001),
            Ok(Action::ToMeshCore {
                map: 0,
                slot: 0,
                text: "Alice Handheld: hi from mt".into()
            })
        );
        assert_eq!(
            b.on_mc_message(&mc(0, "Bob Companion: hi from mc"), false, t0),
            Ok(Action::ToMeshtastic {
                map: 0,
                channel: 3,
                text: "Bob Companion: hi from mc".into()
            })
        );
        assert_eq!(
            b.on_mt_text(&mt(0x1234, 0, "public mt"), t0, 1001),
            Ok(Action::ToMeshCore {
                map: 1,
                slot: 1,
                text: "Alice Handheld: public mt".into()
            })
        );
        assert_eq!(
            b.on_mc_message(&mc(1, "Bob: public mc"), false, t0),
            Ok(Action::ToMeshtastic {
                map: 1,
                channel: 0,
                text: "Bob: public mc".into()
            })
        );
    }

    #[test]
    fn filters_loops_dms_mqtt_backlog_and_unmapped() {
        let mut b = bridge("");
        let t0 = Instant::now();
        assert_eq!(
            b.on_mt_text(&mt(ME, 3, "our own"), t0, 1001),
            Err(Skip::OwnMessage)
        );
        assert_eq!(
            b.on_mt_text(&mt(0, 3, "local"), t0, 1001),
            Err(Skip::OwnMessage)
        );
        let mut dm = mt(0x1, 3, "dm");
        dm.to = ME;
        assert_eq!(b.on_mt_text(&dm, t0, 1001), Err(Skip::DirectMessage));
        let mut mq = mt(0x1, 3, "mqtt");
        mq.via_mqtt = true;
        assert_eq!(b.on_mt_text(&mq, t0, 1001), Err(Skip::ViaMqtt));
        assert_eq!(
            b.on_mt_text(&mt(0x1, 2, "other channel"), t0, 1001),
            Err(Skip::Unmapped)
        );
        assert_eq!(
            b.on_mt_text(&mt(0x1, 3, "replayed"), t0, 1000 + 121),
            Err(Skip::Stale { age_secs: 121 })
        );
        let mut no_clock = mt(0x1, 3, "no rx_time");
        no_clock.rx_time = None;
        assert!(b.on_mt_text(&no_clock, t0, 99_999).is_ok());
        assert_eq!(b.on_mt_text(&mt(0x1, 3, "   "), t0, 1001), Err(Skip::Empty));

        assert_eq!(
            b.on_mc_message(&mc(0, "Old: queued"), true, t0),
            Err(Skip::Backlog)
        );
        assert_eq!(
            b.on_mc_message(&mc(7, "x: y"), false, t0),
            Err(Skip::Unmapped)
        );
        let mut data = mc(0, "x");
        data.txt_type = 1;
        assert_eq!(b.on_mc_message(&data, false, t0), Err(Skip::NotText));
    }

    #[test]
    fn mqtt_relay_can_be_enabled() {
        let mut b = bridge("bridge_mqtt = true");
        let mut mq = mt(0x1, 3, "mqtt ok");
        mq.via_mqtt = true;
        assert!(b.on_mt_text(&mq, Instant::now(), 1001).is_ok());
    }

    #[test]
    fn our_relayed_text_coming_back_is_an_echo() {
        let mut b = bridge("");
        let t0 = Instant::now();
        let Ok(Action::ToMeshCore { text, .. }) = b.on_mt_text(&mt(0x1, 3, "loop?"), t0, 1001)
        else {
            panic!()
        };
        // Another MeshCore gateway hands our own line back to us.
        assert_eq!(
            b.on_mc_message(&mc(0, &format!("MT: {text}")), false, t0),
            Err(Skip::Echo)
        );
    }

    #[test]
    fn respects_direction() {
        let mut b = bridge("direction = \"mt_to_mc\"");
        let t0 = Instant::now();
        assert_eq!(
            b.on_mc_message(&mc(0, "a: b"), false, t0),
            Err(Skip::WrongDirection)
        );
        assert!(b.on_mt_text(&mt(0x1, 3, "ok"), t0, 1001).is_ok());
        let mut b = bridge("direction = \"mc_to_mt\"");
        assert_eq!(
            b.on_mt_text(&mt(0x1, 3, "no"), t0, 1001),
            Err(Skip::WrongDirection)
        );
    }

    #[test]
    fn dedupes_and_rate_limits() {
        let mut b = bridge("");
        let t0 = Instant::now();
        assert!(b.on_mc_message(&mc(1, "A: one"), false, t0).is_ok());
        assert_eq!(
            b.on_mc_message(&mc(1, "A: one"), false, t0),
            Err(Skip::Duplicate)
        );
        assert!(b.on_mc_message(&mc(1, "A: two"), false, t0).is_ok());
        // Public allows a burst of 2, then 1 per minute.
        assert_eq!(
            b.on_mc_message(&mc(1, "A: three"), false, t0),
            Err(Skip::RateLimited)
        );
        let later = t0 + Duration::from_secs(61);
        assert!(b.on_mc_message(&mc(1, "A: four"), false, later).is_ok());
        // The duplicate window expires too.
        assert!(b
            .on_mc_message(&mc(1, "A: one"), false, later + Duration::from_secs(60))
            .is_ok());
        // Directions have separate buckets.
        assert!(b.on_mt_text(&mt(0x1, 0, "mt side"), t0, 1001).is_ok());
    }

    #[test]
    fn needs_the_meshtastic_side_resolved() {
        let mut b = bridge("");
        b.on_mt_disconnected();
        assert_eq!(
            b.on_mc_message(&mc(0, "a: b"), false, Instant::now()),
            Err(Skip::NoTarget)
        );
        let problems = b.on_mt_connected(
            ME,
            &[ChannelInfo {
                index: 0,
                name: String::new(),
                primary: true,
            }],
        );
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("--ch-add Bridge"));
    }

    #[test]
    fn truncates_on_utf8_boundaries() {
        assert_eq!(truncate_utf8("short", 10), "short");
        let t = truncate_utf8("ééééé", 7); // 10 bytes -> 4 kept + "…"
        assert_eq!(t, "éé…");
        assert!(t.len() <= 7);
        let mut b = bridge("");
        let long = "x".repeat(300);
        let Ok(Action::ToMeshCore { text, .. }) =
            b.on_mt_text(&mt(0x1, 3, &long), Instant::now(), 1001)
        else {
            panic!()
        };
        assert_eq!(text.len(), 160 - "MT: ".len());
        assert!(text.ends_with('…'));
        let Ok(Action::ToMeshtastic { text, .. }) =
            b.on_mc_message(&mc(0, &long), false, Instant::now())
        else {
            panic!()
        };
        assert_eq!(text.len(), MT_MAX_TEXT);
    }
}
