# mesh-bridge

Relay channel text messages between **MeshCore** and **Meshtastic**.

MeshCore and Meshtastic can't decode each other's packets, so bridging
happens at the message level. mesh-bridge reads a channel message on one
mesh and sends it again as new text on the other:

```
MeshCore companion (TCP)                       meshtasticd API (TCP 4403)
e.g. openhop-repeater          ◀── mesh-bridge ──▶   e.g. on the same Pi
identity "MT", 127.0.0.1:5000                        (via mesh-proxy or a radio)
```

- MeshCore → Meshtastic: `Alice: hi` is sent on the paired Meshtastic channel
  by meshtasticd's node.
- Meshtastic → MeshCore: `Bob: hi` is sent on the paired MeshCore channel by
  the companion, so MeshCore users see sender **MT** with text `Bob: hi`.

Only channel broadcasts are bridged. Direct messages can't be, because the
two networks' identities are unrelated.

## Safety

- **Loops:** it ignores its own node, MQTT-sourced Meshtastic packets (unless
  `bridge_mqtt`), and its own relayed lines when they come back.
- **Backlog:** both daemons replay queued messages to a newly connected
  client. Those are dropped: anything older than `max_age_secs` on
  Meshtastic, and the connect-time drain on MeshCore.
- **Duplicates:** the same message within 60 s is relayed once.
- **Rate limit:** each channel pair has a token bucket per direction
  (`rate_burst`, `rate_per_minute`).
- **Length:** text is truncated on a UTF-8 boundary with `…`, to 200 bytes on
  Meshtastic and 156 bytes on MeshCore (160 minus `MT: `).

**Public channels** can be bridged but are off by default. Every relayed
message costs airtime on both meshes, and many local communities don't want
bridged traffic on their public channel.

## Install

```sh
nix develop
just deb                                  # target/debian/mesh-bridge_<ver>_arm64.deb
PI_HOST=pi@raspberrypi just install-pi    # or: sudo apt install ./mesh-bridge_*.deb
```

The package installs `/usr/bin/mesh-bridge`, `mesh-bridge.service` (running as
the `mesh-bridge` system user) and `/etc/mesh-bridge/mesh-bridge.toml`. The
config is a conffile, `root:mesh-bridge 0640`, because it holds channel
secrets. **The service won't run until the config has a real channel secret.**
It exits with code 78 and systemd doesn't restart it; check
`journalctl -u mesh-bridge`.

## Setup

### 1. MeshCore companion (openhop-repeater)

Add a companion identity to `/etc/openhop_repeater/config.yaml` and restart
openhop:

```yaml
identities:
  companions:
    - name: bridge
      identity_key: "<64 hex characters>"   # e.g. openssl rand -hex 32
      settings:
        node_name: MT          # MeshCore users see this as the sender
        tcp_port: 5000
        bind_address: 127.0.0.1
        tcp_timeout: 0         # the bridge stays connected
```

A companion takes one client at a time. mesh-bridge owns its channel slots:
it sets them on every connect and clears any others.

### 2. The private Bridge channel

1. Generate a MeshCore channel secret (`openssl rand -hex 16`) and put it in
   `meshcore_secret`. On each MeshCore device, add a private channel named
   **Bridge** with that secret.
2. Add a Meshtastic channel named **Bridge**:
   `meshtastic --host localhost --ch-add Bridge`. Leave its MQTT uplink and
   downlink off, and share it with your Meshtastic devices.
3. `sudo systemctl restart mesh-bridge`, then send on Bridge from either side.

### 3. Optional: public channels

Set `enabled = true` on the `public` bridge. The MeshCore Public key is built
in, and `meshtastic_channel = "primary"` means the Meshtastic primary channel.

## Operating notes

- **One API client at a time:** meshtasticd serves one client at a time. The
  `meshtastic` CLI briefly disconnects the bridge, and it reconnects by itself.
- **Logs:** `journalctl -u mesh-bridge` shows one line per relay and per
  notable skip (rate-limited, stale, echo, ...).
- **Testing:** `mesh-bridge mc-listen|mc-send` and `mt-listen|mt-send` test
  each side on its own. Stop the service first, because each side takes one
  client.
