{
  lib,
  stdenv,
  rustPlatform,
  cmake,
  perl,
  src,
  t3code-quic-workspace ? null,
}:
let
  version = (lib.importJSON ../apps/server/package.json).version;
  meta = {
    description = "Standalone QUIC flaky-link server daemon with update handover for T3 Code";
    homepage = "https://github.com/pingdotgg/t3code";
    license = lib.licenses.mit;
    mainProgram = "t3-quic-bridge";
    platforms = lib.platforms.linux ++ lib.platforms.darwin;
  };
in
if t3code-quic-workspace != null then
  let
    built = t3code-quic-workspace.workspaceMembers."t3-quic-server".build;
  in
  stdenv.mkDerivation {
    pname = "t3code-quic-bridge";
    inherit version meta;
    dontUnpack = true;
    dontConfigure = true;
    dontBuild = true;
    installPhase = ''
      runHook preInstall
      install -Dm755 "${built}/bin/t3-quic-bridge" "$out/bin/t3-quic-bridge"
      runHook postInstall
    '';
    passthru = {
      workspace = t3code-quic-workspace;
      tests = {
        core = t3code-quic-workspace.test.check."t3-quic-core";
        server = t3code-quic-workspace.test.check."t3-quic-server";
      };
    };
  }
else
  rustPlatform.buildRustPackage {
    pname = "t3code-quic-bridge";
    inherit version src meta;
    sourceRoot = "${src.name}/native/quic-bridge";
    cargoLock.lockFile = ../native/quic-bridge/Cargo.lock;
    nativeBuildInputs = [
      cmake
      perl
    ];
    dontUseCmakeConfigure = true;
    cargoBuildFlags = [
      "-p"
      "t3-quic-server"
    ];
    cargoTestFlags = [
      "-p"
      "t3-quic-core"
      "-p"
      "t3-quic-server"
    ];
  }
