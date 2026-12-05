{ lib, rustPlatform }:

let
  manifest = (lib.importTOML ../Cargo.toml).package;
in
rustPlatform.buildRustPackage {
  pname = manifest.name;
  inherit (manifest) version;

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../src
      ../mesh-bridge.toml.example
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;

  postInstall = ''
    install -Dm644 mesh-bridge.toml.example $out/share/mesh-bridge/mesh-bridge.toml.example
  '';

  meta = {
    description = manifest.description;
    license = lib.licenses.mit;
    mainProgram = "mesh-bridge";
    platforms = lib.platforms.linux;
  };
}
