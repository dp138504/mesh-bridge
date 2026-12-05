mod bridge;
mod config;
mod meshcore;
mod meshtastic;
mod serve;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use tracing::info;

use meshcore::client::{ChannelSpec, Event};
use meshcore::proto::{parse_secret, PUBLIC_SECRET};

/// sysexits.h EX_CONFIG.
const EX_CONFIG: i32 = 78;

#[derive(Parser)]
#[command(version, about = "Relay channel text between MeshCore and Meshtastic")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Args)]
struct McArgs {
    /// MeshCore companion address.
    #[arg(long, default_value = "127.0.0.1:5000")]
    mc_addr: String,
    /// Channel slot to configure, in order: `Public` or `NAME=32-hex-secret`.
    #[arg(long = "channel", required = true)]
    channels: Vec<String>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Relay between MeshCore and Meshtastic as configured.
    Serve {
        #[arg(short, long, default_value = "/etc/mesh-bridge/mesh-bridge.toml")]
        config: std::path::PathBuf,
    },
    /// Validate the config file (including secret files) and exit.
    Check {
        #[arg(short, long, default_value = "/etc/mesh-bridge/mesh-bridge.toml")]
        config: std::path::PathBuf,
    },
    /// Connect to the MeshCore companion and print channel messages.
    McListen(McArgs),
    /// Send one channel message through the MeshCore companion.
    McSend {
        #[command(flatten)]
        mc: McArgs,
        /// Channel name to send on.
        #[arg(long)]
        to: String,
        text: String,
    },
    /// Connect to meshtasticd and print text messages.
    MtListen {
        /// meshtasticd API address.
        #[arg(long, default_value = "127.0.0.1:4403")]
        mt_addr: String,
    },
    /// Send one text message through meshtasticd.
    MtSend {
        #[arg(long, default_value = "127.0.0.1:4403")]
        mt_addr: String,
        /// Channel name, index, or `primary`.
        #[arg(long)]
        to: String,
        text: String,
    },
}

/// Find a meshtasticd channel by name, index or `primary`.
fn find_mt_channel(channels: &[meshtastic::client::ChannelInfo], want: &str) -> Option<u8> {
    if want.eq_ignore_ascii_case("primary") {
        return channels.iter().find(|c| c.primary).map(|c| c.index);
    }
    if let Some(c) = channels.iter().find(|c| c.name == want) {
        return Some(c.index);
    }
    want.parse::<u8>()
        .ok()
        .filter(|i| channels.iter().any(|c| c.index == *i))
}

fn parse_channel(s: &str) -> Result<ChannelSpec> {
    match s.split_once('=') {
        Some((name, hex)) => Ok(ChannelSpec {
            name: name.to_owned(),
            secret: parse_secret(hex).with_context(|| format!("channel {name}"))?,
        }),
        None if s.eq_ignore_ascii_case("public") => Ok(ChannelSpec {
            name: "Public".into(),
            secret: PUBLIC_SECRET,
        }),
        None => bail!("channel {s:?} needs a secret: {s}=<32 hex characters>"),
    }
}

fn specs(args: &McArgs) -> Result<Vec<ChannelSpec>> {
    args.channels.iter().map(|c| parse_channel(c)).collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Cli::parse().cmd {
        Cmd::Serve { config } => {
            let cfg = match config::Config::load(&config) {
                Ok(c) => c,
                Err(e) => {
                    // EX_CONFIG: the systemd unit does not restart on this.
                    eprintln!("mesh-bridge: invalid configuration: {e:#}");
                    std::process::exit(EX_CONFIG);
                }
            };
            serve::run(cfg).await?
        }
        Cmd::Check { config } => {
            let cfg = config::Config::load(&config)?;
            let on = cfg.enabled();
            println!(
                "config OK: {} enabled bridge(s): {}",
                on.len(),
                on.iter()
                    .map(|b| format!(
                        "{} ({} <-> {})",
                        b.name, b.meshcore_channel, b.meshtastic_channel
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        Cmd::McListen(args) => {
            let channels = specs(&args)?;
            let (_handle, mut events) = meshcore::client::spawn(args.mc_addr, channels.clone());
            while let Some(ev) = events.recv().await {
                match ev {
                    Event::ChannelMessage { msg: m, backlog } => {
                        let ch = channels
                            .get(usize::from(m.channel_idx))
                            .map_or("?", |c| c.name.as_str());
                        info!(channel = ch, snr = ?m.snr_db, hops = m.path_len, backlog, text = m.text, "message");
                    }
                    other => info!(?other, "event"),
                }
            }
        }
        Cmd::McSend { mc, to, text } => {
            let channels = specs(&mc)?;
            let Some(idx) = channels.iter().position(|c| c.name == to) else {
                bail!("--to {to:?} is not one of the --channel names");
            };
            let (handle, mut events) = meshcore::client::spawn(mc.mc_addr, channels);
            loop {
                match events.recv().await {
                    Some(Event::Connected { name }) => {
                        info!(name, "connected");
                        break;
                    }
                    Some(Event::Disconnected { reason }) => bail!("could not connect: {reason}"),
                    Some(_) => {}
                    None => bail!("client stopped"),
                }
            }
            handle.send_channel_text(idx as u8, &text).await?;
            info!(channel = to, "sent");
        }
        Cmd::MtListen { mt_addr } => {
            let (_handle, mut events) = meshtastic::client::spawn(mt_addr);
            while let Some(ev) = events.recv().await {
                match ev {
                    meshtastic::client::Event::Text(t) => info!(
                        from = format!("!{:08x}", t.from),
                        name = ?t.long_name,
                        channel = t.channel,
                        dm = t.to != meshtastic::proto::BROADCAST,
                        mqtt = t.via_mqtt,
                        snr = t.rx_snr,
                        text = t.text,
                        "text"
                    ),
                    other => info!(?other, "event"),
                }
            }
        }
        Cmd::MtSend { mt_addr, to, text } => {
            let (handle, mut events) = meshtastic::client::spawn(mt_addr);
            let idx = loop {
                match events.recv().await {
                    Some(meshtastic::client::Event::Connected { channels, .. }) => {
                        break find_mt_channel(&channels, &to).with_context(|| {
                            format!(
                                "no channel {to:?}; have {:?}",
                                channels
                                    .iter()
                                    .map(|c| (c.index, &c.name))
                                    .collect::<Vec<_>>()
                            )
                        })?;
                    }
                    Some(meshtastic::client::Event::Disconnected { reason }) => {
                        bail!("could not connect: {reason}")
                    }
                    Some(_) => {}
                    None => bail!("client stopped"),
                }
            };
            handle.send_text(idx, &text).await?;
            // Give the write a moment to leave before the process exits.
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            info!(channel = idx, "sent");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_channel_args() {
        assert_eq!(parse_channel("public").unwrap().secret, PUBLIC_SECRET);
        let b = parse_channel("Bridge=000102030405060708090a0b0c0d0e0f").unwrap();
        assert_eq!((b.name.as_str(), b.secret[15]), ("Bridge", 15));
        assert!(parse_channel("Bridge").is_err());
    }

    #[test]
    fn finds_meshtastic_channels() {
        use meshtastic::client::ChannelInfo;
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
        assert_eq!(find_mt_channel(&chans, "primary"), Some(0));
        assert_eq!(find_mt_channel(&chans, "Bridge"), Some(3));
        assert_eq!(find_mt_channel(&chans, "3"), Some(3));
        assert_eq!(find_mt_channel(&chans, "2"), None);
        assert_eq!(find_mt_channel(&chans, "bridge"), None);
    }
}
