target := "aarch64-unknown-linux-musl"
pi := env_var_or_default("PI_HOST", "meshpi")

build-pi:
    cargo build --release --target {{target}}

test:
    cargo test

# Copy the binary to the Pi without installing it.
deploy: build-pi
    scp target/{{target}}/release/mesh-bridge {{pi}}:/tmp/mesh-bridge
