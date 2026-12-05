# Evaluate a NixOS system with the module enabled and check the unit it
# generates; also check that inline secrets trigger the store warning.
{ self, nixpkgs, pkgs }:

let
  lib = nixpkgs.lib;
  evalWith = serviceCfg:
    (lib.nixosSystem {
      modules = [
        self.nixosModules.default
        {
          nixpkgs.hostPlatform = pkgs.stdenv.hostPlatform.system;
          boot.isContainer = true;
          system.stateVersion = "25.11";
          services.mesh-bridge = { enable = true; } // serviceCfg;
        }
      ];
    }).config;

  ours = cfg: builtins.filter (lib.hasInfix "services.mesh-bridge") cfg.warnings;

  good = evalWith {
    settings.bridge = [
      {
        name = "bridge";
        meshcore_channel = "Bridge";
        meshcore_secret_file = "/run/credentials/mesh-bridge.service/bridge";
        meshtastic_channel = "Bridge";
      }
    ];
    credentials.bridge = "/run/secrets/bridge";
  };
  inline = evalWith {
    settings.bridge = [
      {
        name = "b";
        meshcore_channel = "B";
        meshcore_secret = "000102030405060708090a0b0c0d0e0f";
        meshtastic_channel = "B";
      }
    ];
  };

  unit = good.systemd.units."mesh-bridge.service".unit;
  exe = lib.getExe self.packages.${pkgs.stdenv.hostPlatform.system}.default;
in
assert ours good == [ ];
assert builtins.length (ours inline) == 1;
pkgs.runCommand "mesh-bridge-module-check" { } ''
  set -eu
  u=${unit}/mesh-bridge.service
  grep -qx 'DynamicUser=true' $u
  grep -qx 'RestartPreventExitStatus=78' $u
  grep -q '^After=.*meshtasticd.service' $u
  grep -q '^ExecStart=.*/bin/mesh-bridge serve -c %d/config$' $u
  grep -qx 'LoadCredential=bridge:/run/secrets/bridge' $u

  # Validate the generated TOML, pointing the secret at a test file.
  cfgfile=$(sed -n 's/^LoadCredential=config:\(.*\)$/\1/p' $u)
  echo 000102030405060708090a0b0c0d0e0f > secret
  sed "s|/run/credentials/mesh-bridge.service/bridge|$PWD/secret|" "$cfgfile" > cfg.toml
  ${exe} check -c cfg.toml | tee result
  grep -q 'bridge (Bridge <-> Bridge)' result
  touch $out
''
