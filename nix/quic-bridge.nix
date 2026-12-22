{
  lib,
  rustPlatform,
  cmake,
  perl,
  src,
}:
rustPlatform.buildRustPackage {
  pname = "t3code-quic-bridge";
  version = (lib.importJSON ../apps/server/package.json).version;
  inherit src;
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
  meta = {
    description = "Standalone QUIC flaky-link server daemon with update handover for T3 Code";
    homepage = "https://github.com/pingdotgg/t3code";
    license = lib.licenses.mit;
    mainProgram = "t3-quic-bridge";
    platforms = lib.platforms.linux ++ lib.platforms.darwin;
  };
}
