self:
{ config, lib, pkgs, ... }:

let
  cfg = config.services.mesh-bridge;
  toml = pkgs.formats.toml { };
  configFile =
    if cfg.configFile != null then cfg.configFile else toml.generate "mesh-bridge.toml" cfg.settings;
  inlineSecrets = builtins.filter (b: b ? meshcore_secret) (cfg.settings.bridge or [ ]);
in
{
  options.services.mesh-bridge = {
    enable = lib.mkEnableOption "mesh-bridge, which relays channel text between MeshCore and Meshtastic";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "mesh-bridge.packages.\${system}.default";
      description = "The mesh-bridge package to use.";
    };

    settings = lib.mkOption {
      inherit (toml) type;
      default = { };
      description = ''
        Contents of mesh-bridge.toml (see mesh-bridge.toml.example in the
        package). This is written to the world-readable Nix store, so keep
        channel secrets out of it: use `meshcore_secret_file` pointing at a
        file from {option}`services.mesh-bridge.credentials`.
      '';
      example = lib.literalExpression ''
        {
          bridge = [
            {
              name = "bridge";
              meshcore_channel = "Bridge";
              meshcore_secret_file = "/run/credentials/mesh-bridge.service/bridge";
              meshtastic_channel = "Bridge";
            }
          ];
        }
      '';
    };

    configFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      example = lib.literalExpression "config.sops.templates.\"mesh-bridge.toml\".path";
      description = ''
        Use this mesh-bridge.toml instead of `settings`. It is passed to the
        service as a systemd credential, so it can be a root-only file. Give
        it as a string: a Nix path literal would be copied into the store.
      '';
    };

    credentials = lib.mkOption {
      type = lib.types.attrsOf lib.types.path;
      default = { };
      example = lib.literalExpression ''{ bridge = config.sops.secrets."mesh-bridge/bridge".path; }'';
      description = ''
        Files handed to the service with `LoadCredential=`. Each one is readable
        by the service as `/run/credentials/mesh-bridge.service/<name>`, for
        example as a bridge's `meshcore_secret_file`. The source files can be
        root-only.
      '';
    };

    logLevel = lib.mkOption {
      type = lib.types.str;
      default = "info";
      description = "RUST_LOG filter.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = (cfg.settings != { }) != (cfg.configFile != null);
        message = "services.mesh-bridge: set exactly one of `settings` and `configFile`.";
      }
      {
        assertion = !(cfg.credentials ? config);
        message = "services.mesh-bridge.credentials: the name `config` is reserved for the config file.";
      }
    ];

    warnings = lib.optional (inlineSecrets != [ ]) ''
      services.mesh-bridge.settings contains an inline meshcore_secret, which
      ends up world-readable in the Nix store. Use meshcore_secret_file with
      services.mesh-bridge.credentials instead.
    '';

    environment.systemPackages = [ cfg.package ];

    systemd.services.mesh-bridge = {
      description = "mesh-bridge: relay channel text between MeshCore and Meshtastic";
      wantedBy = [ "multi-user.target" ];
      # Ordering only: both daemons are optional, reached over localhost TCP,
      # and the bridge reconnects on its own if either restarts.
      after = [ "network.target" "openhop-repeater.service" "meshtasticd.service" ];
      environment.RUST_LOG = cfg.logLevel;
      serviceConfig = {
        ExecStart = "${lib.getExe cfg.package} serve -c %d/config";
        LoadCredential =
          [ "config:${configFile}" ]
          ++ lib.mapAttrsToList (name: path: "${name}:${path}") cfg.credentials;
        DynamicUser = true;
        Restart = "always";
        RestartSec = 5;
        # A configuration error (exit 78) needs a human, not a restart loop.
        RestartPreventExitStatus = 78;

        NoNewPrivileges = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectKernelLogs = true;
        ProtectControlGroups = true;
        ProtectClock = true;
        ProtectHostname = true;
        RestrictAddressFamilies = [ "AF_INET" "AF_INET6" "AF_UNIX" ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        SystemCallArchitectures = "native";
        CapabilityBoundingSet = "";
      };
    };
  };
}
