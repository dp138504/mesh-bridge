target := "aarch64-unknown-linux-musl"
pi := env_var_or_default("PI_HOST", "meshpi")

build-pi:
    cargo build --release --target {{target}}

test:
    cargo test

# Copy the binary to the Pi without installing it.
deploy: build-pi
    scp target/{{target}}/release/mesh-bridge {{pi}}:/tmp/mesh-bridge

# Build the arm64 .deb (target/debian/).
deb:
    cargo deb --target {{target}}

# Build the .deb and install (or upgrade) it on the Pi.
install-pi: deb
    #!/bin/sh
    set -eu
    deb=$(ls -t target/debian/mesh-bridge_*_arm64.deb | head -1)
    scp -q "$deb" {{pi}}:/tmp/
    ssh {{pi}} "sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --reinstall /tmp/$(basename "$deb")"
