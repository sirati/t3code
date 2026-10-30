# Shared by the NixOS and Home Manager modules: a reload replaces the running server in place.
{ lib }:
{
  option = lib.mkOption {
    type = lib.types.bool;
    default = false;
    description = ''
      Make a reload (and a configuration switch) hand the running server's listener and its idle
      provider processes to a new server process instead of restarting it. Needs systemd.
    '';
  };

  environment = cfg: lib.optionalAttrs cfg.seamlessReload { T3CODE_RELOADABLE = "1"; };

  serviceConfig =
    cfg: escapeExec:
    lib.optionalAttrs cfg.seamlessReload {
      # The successor reports itself as the new main process.
      NotifyAccess = "all";
      # A reload waits for the successor to start, migrations included.
      TimeoutStartSec = "35min";
      ExecReload = lib.concatMapStringsSep " " escapeExec [
        "${cfg.package}/bin/t3"
        "reload"
        "--base-dir"
        cfg.stateDirectory
        "--executable"
        "${cfg.package}/bin/t3"
      ];
    };
}
