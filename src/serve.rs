//! `serve`: run both clients and relay between them.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Result};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::bridge::{Action, Bridge, Skip};
use crate::config::Config;
use crate::{meshcore, meshtastic};

fn unix_now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as u32)
        .unwrap_or(0)
}

/// Sends for one side go through a single task so they stay in order.
struct Outbox {
    tx: mpsc::UnboundedSender<(String, u8, String)>,
}

impl Outbox {
    fn meshcore(h: meshcore::client::Handle) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<(String, u8, String)>();
        tokio::spawn(async move {
            while let Some((label, slot, text)) = rx.recv().await {
                match h.send_channel_text(slot, &text).await {
                    Ok(()) => info!(bridge = label, to = "meshcore", text, "relayed"),
                    Err(e) => warn!(bridge = label, to = "meshcore", text, "relay failed: {e:#}"),
                }
            }
        });
        Self { tx }
    }

    fn meshtastic(h: meshtastic::client::Handle) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<(String, u8, String)>();
        tokio::spawn(async move {
            while let Some((label, channel, text)) = rx.recv().await {
                match h.send_text(channel, &text).await {
                    Ok(()) => info!(bridge = label, to = "meshtastic", text, "relayed"),
                    Err(e) => warn!(
                        bridge = label,
                        to = "meshtastic",
                        text,
                        "relay failed: {e:#}"
                    ),
                }
            }
        });
        Self { tx }
    }

    fn push(&self, label: &str, target: u8, text: String) {
        let _ = self.tx.send((label.to_owned(), target, text));
    }
}

fn report(from: &str, text: &str, skip: &Skip) {
    if skip.is_routine() {
        debug!(from, text, reason = %skip, "not relayed");
    } else {
        info!(from, text, reason = %skip, "not relayed");
    }
}

pub async fn run(cfg: Config) -> Result<()> {
    let maps = cfg.enabled();
    let specs = maps
        .iter()
        .map(|m| m.channel_spec())
        .collect::<Result<Vec<_>>>()?;
    for (slot, m) in maps.iter().enumerate() {
        info!(
            bridge = m.name,
            slot,
            meshcore = m.meshcore_channel,
            meshtastic = m.meshtastic_channel,
            direction = ?m.direction,
            "bridge configured"
        );
    }
    let (mc, mut mc_events) = meshcore::client::spawn(cfg.meshcore.addr.clone(), specs);
    let (mt, mut mt_events) = meshtastic::client::spawn(cfg.meshtastic.addr.clone());
    let to_mc = Outbox::meshcore(mc);
    let to_mt = Outbox::meshtastic(mt);
    let mut bridge = Bridge::new(maps, cfg.max_age_secs);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    let dispatch = |bridge: &Bridge, a: Action| match a {
        Action::ToMeshCore { map, slot, text } => to_mc.push(bridge.map_name(map), slot, text),
        Action::ToMeshtastic { map, channel, text } => {
            to_mt.push(bridge.map_name(map), channel, text)
        }
    };

    loop {
        tokio::select! {
            ev = mc_events.recv() => {
                let Some(ev) = ev else { bail!("meshcore client stopped") };
                match ev {
                    meshcore::client::Event::Connected { name } => bridge.on_mc_connected(&name),
                    meshcore::client::Event::Disconnected { .. } => {}
                    meshcore::client::Event::ChannelMessage { msg, backlog } => {
                        match bridge.on_mc_message(&msg, backlog, Instant::now()) {
                            Ok(a) => dispatch(&bridge, a),
                            Err(s) => report("meshcore", &msg.text, &s),
                        }
                    }
                }
            }
            ev = mt_events.recv() => {
                let Some(ev) = ev else { bail!("meshtastic client stopped") };
                match ev {
                    meshtastic::client::Event::Connected { my_node, channels } => {
                        for p in bridge.on_mt_connected(my_node, &channels) {
                            warn!("{p}");
                        }
                    }
                    meshtastic::client::Event::Disconnected { .. } => bridge.on_mt_disconnected(),
                    meshtastic::client::Event::Text(t) => {
                        match bridge.on_mt_text(&t, Instant::now(), unix_now()) {
                            Ok(a) => dispatch(&bridge, a),
                            Err(s) => report("meshtastic", &t.text, &s),
                        }
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("interrupted, shutting down");
                return Ok(());
            }
            _ = term.recv() => {
                info!("terminated, shutting down");
                return Ok(());
            }
        }
    }
}
