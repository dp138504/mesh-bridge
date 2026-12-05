mod meshcore;
mod meshtastic;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use tracing::info;

use meshcore::client::{ChannelSpec, Event};
use meshcore::proto::{parse_secret, PUBLIC_SECRET};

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
        Cmd::McListen(args) => {
            let channels = specs(&args)?;
            let (_handle, mut events) = meshcore::client::spawn(args.mc_addr, channels.clone());
            while let Some(ev) = events.recv().await {
                match ev {
                    Event::ChannelMessage(m) => {
                        let ch = channels
                            .get(usize::from(m.channel_idx))
                            .map_or("?", |c| c.name.as_str());
                        info!(channel = ch, snr = ?m.snr_db, hops = m.path_len, text = m.text, "message");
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
}
