//! mesh-bridge configuration (TOML).

use std::path::Path;

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;

use crate::meshcore::client::ChannelSpec;
use crate::meshcore::proto::{parse_secret, PUBLIC_SECRET};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub meshcore: Endpoint<McDefault>,
    #[serde(default)]
    pub meshtastic: Endpoint<MtDefault>,
    /// Drop Meshtastic messages older than this (meshtasticd replays its
    /// queue to every new client).
    #[serde(default = "default_max_age")]
    pub max_age_secs: u32,
    #[serde(rename = "bridge", default)]
    pub bridges: Vec<BridgeConfig>,
}

fn default_max_age() -> u32 {
    120
}

pub trait DefaultAddr {
    const ADDR: &'static str;
}
#[derive(Debug, Clone)]
pub struct McDefault;
impl DefaultAddr for McDefault {
    const ADDR: &'static str = "127.0.0.1:5000";
}
#[derive(Debug, Clone)]
pub struct MtDefault;
impl DefaultAddr for MtDefault {
    const ADDR: &'static str = "127.0.0.1:4403";
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint<D: DefaultAddr> {
    #[serde(default = "Endpoint::<D>::default_addr")]
    pub addr: String,
    #[serde(skip)]
    _d: std::marker::PhantomData<D>,
}

impl<D: DefaultAddr> Endpoint<D> {
    fn default_addr() -> String {
        D::ADDR.into()
    }
}

impl<D: DefaultAddr> Default for Endpoint<D> {
    fn default() -> Self {
        Self {
            addr: D::ADDR.into(),
            _d: std::marker::PhantomData,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Both,
    McToMt,
    MtToMc,
}

impl Direction {
    pub fn mc_to_mt(self) -> bool {
        matches!(self, Direction::Both | Direction::McToMt)
    }
    pub fn mt_to_mc(self) -> bool {
        matches!(self, Direction::Both | Direction::MtToMc)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BridgeConfig {
    /// Label for logs.
    pub name: String,
    #[serde(default = "yes")]
    pub enabled: bool,
    /// MeshCore channel name (unique; openhop matches messages by name).
    pub meshcore_channel: String,
    /// 32 hex characters; may be omitted for the channel named "Public".
    pub meshcore_secret: Option<String>,
    /// Read the 32-hex-character secret from this file instead (e.g. a
    /// systemd credential or agenix secret), keeping it out of the config.
    pub meshcore_secret_file: Option<std::path::PathBuf>,
    /// meshtasticd channel name, or "primary" for the primary channel.
    pub meshtastic_channel: String,
    #[serde(default = "both")]
    pub direction: Direction,
    /// Also relay Meshtastic packets that arrived via MQTT.
    #[serde(default)]
    pub bridge_mqtt: bool,
    /// Messages allowed in a burst, per direction.
    #[serde(default = "default_burst")]
    pub rate_burst: u32,
    /// Sustained messages per minute, per direction.
    #[serde(default = "default_per_minute")]
    pub rate_per_minute: u32,
}

fn yes() -> bool {
    true
}
fn both() -> Direction {
    Direction::Both
}
fn default_burst() -> u32 {
    5
}
fn default_per_minute() -> u32 {
    10
}

impl BridgeConfig {
    pub fn channel_spec(&self) -> Result<ChannelSpec> {
        let from_file = match &self.meshcore_secret_file {
            Some(path) => Some(std::fs::read_to_string(path).with_context(|| {
                format!(
                    "bridge {:?}: reading meshcore_secret_file {}",
                    self.name,
                    path.display()
                )
            })?),
            None => None,
        };
        ensure!(
            self.meshcore_secret.is_none() || from_file.is_none(),
            "bridge {:?}: set meshcore_secret or meshcore_secret_file, not both",
            self.name
        );
        let secret = match self.meshcore_secret.as_ref().or(from_file.as_ref()) {
            Some(hex) => parse_secret(hex)
                .with_context(|| format!("bridge {:?}: meshcore secret", self.name))?,
            None if self.meshcore_channel.eq_ignore_ascii_case("public") => PUBLIC_SECRET,
            None => bail!(
                "bridge {:?}: meshcore_secret is required for channel {:?}",
                self.name,
                self.meshcore_channel
            ),
        };
        ensure!(
            secret != [0; 16],
            "bridge {:?}: meshcore_secret is still the all-zero placeholder; generate one with `openssl rand -hex 16`",
            self.name
        );
        Ok(ChannelSpec {
            name: self.meshcore_channel.clone(),
            secret,
        })
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("in {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let cfg: Config = toml::from_str(text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// The bridges that are switched on, in config order. Their index in this
    /// list is also their MeshCore companion channel slot.
    pub fn enabled(&self) -> Vec<BridgeConfig> {
        self.bridges.iter().filter(|b| b.enabled).cloned().collect()
    }

    fn validate(&self) -> Result<()> {
        let on = self.enabled();
        ensure!(!on.is_empty(), "no enabled [[bridge]] entries");
        for (i, b) in on.iter().enumerate() {
            b.channel_spec()?;
            ensure!(
                b.rate_burst > 0 && b.rate_per_minute > 0,
                "bridge {:?}: rates must be > 0",
                b.name
            );
            for other in &on[..i] {
                ensure!(
                    !other
                        .meshcore_channel
                        .eq_ignore_ascii_case(&b.meshcore_channel),
                    "bridges {:?} and {:?} share MeshCore channel {:?}",
                    other.name,
                    b.name,
                    b.meshcore_channel
                );
                ensure!(
                    other.meshtastic_channel != b.meshtastic_channel,
                    "bridges {:?} and {:?} share Meshtastic channel {:?}",
                    other.name,
                    b.name,
                    b.meshtastic_channel
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../mesh-bridge.toml.example");

    #[test]
    fn example_needs_a_real_secret_then_parses() {
        let err = Config::parse(EXAMPLE).unwrap_err();
        assert!(format!("{err:#}").contains("placeholder"));
        let filled = EXAMPLE.replace(
            "00000000000000000000000000000000",
            "000102030405060708090a0b0c0d0e0f",
        );
        let c = Config::parse(&filled).unwrap();
        assert_eq!(c.meshcore.addr, "127.0.0.1:5000");
        assert_eq!(c.meshtastic.addr, "127.0.0.1:4403");
        assert_eq!(c.max_age_secs, 120);
        let on = c.enabled();
        assert_eq!(on.len(), 1, "Public is off by default");
        assert_eq!(
            (on[0].name.as_str(), on[0].direction),
            ("bridge", Direction::Both)
        );
        let public = c.bridges.iter().find(|b| b.name == "public").unwrap();
        assert_eq!(public.channel_spec().unwrap().secret, PUBLIC_SECRET);
        assert!(public.rate_per_minute < on[0].rate_per_minute);
    }

    fn with(extra: &str) -> Result<Config> {
        Config::parse(&format!(
            "[[bridge]]\nname = \"a\"\nmeshcore_channel = \"Bridge\"\nmeshcore_secret = \"000102030405060708090a0b0c0d0e0f\"\nmeshtastic_channel = \"Bridge\"\n{extra}"
        ))
    }

    #[test]
    fn validates() {
        assert!(with("").is_ok());
        let dup = "[[bridge]]\nname = \"b\"\nmeshcore_channel = \"bridge\"\nmeshcore_secret = \"000102030405060708090a0b0c0d0e0f\"\nmeshtastic_channel = \"Other\"\n";
        assert!(
            with(dup).is_err(),
            "MeshCore names must differ (case-insensitively)"
        );
        let no_secret = "[[bridge]]\nname = \"c\"\nmeshcore_channel = \"Secret\"\nmeshtastic_channel = \"Other\"\n";
        assert!(with(no_secret).is_err());
        assert!(with("direction = \"sideways\"").is_err());
        assert!(with("rate_burst = 0").is_err());
        let zero = "[[bridge]]\nname = \"z\"\nmeshcore_channel = \"Z\"\nmeshcore_secret = \"00000000000000000000000000000000\"\nmeshtastic_channel = \"Z\"\n";
        let err = Config::parse(zero).unwrap_err();
        assert!(format!("{err:#}").contains("placeholder"));
        assert!(Config::parse("").is_err(), "needs an enabled bridge");
    }

    #[test]
    fn reads_secret_from_file() {
        let dir = std::env::temp_dir().join(format!("mesh-bridge-secret-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secret = dir.join("secret");
        std::fs::write(&secret, "000102030405060708090a0b0c0d0e0f\n").unwrap();
        let cfg = format!(
            "[[bridge]]\nname = \"f\"\nmeshcore_channel = \"F\"\nmeshcore_secret_file = \"{}\"\nmeshtastic_channel = \"F\"\n",
            secret.display()
        );
        let c = Config::parse(&cfg).unwrap();
        assert_eq!(c.enabled()[0].channel_spec().unwrap().secret[15], 15);

        let both = cfg.replace(
            "meshcore_secret_file",
            "meshcore_secret = \"000102030405060708090a0b0c0d0e0f\"\nmeshcore_secret_file",
        );
        assert!(Config::parse(&both).is_err(), "not both");
        let missing = cfg.replace("secret\"", "nope\"");
        assert!(Config::parse(&missing).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
