{
  lib,
  rustPlatform,
  src,
}:
rustPlatform.buildRustPackage {
  pname = "t3code-quic-bridge";
  version = (lib.importJSON ../apps/server/package.json).version;
  inherit src;
  sourceRoot = "${src.name}/native/quic-bridge";
  cargoLock.lockFile = ../native/quic-bridge/Cargo.lock;
  meta = {
    description = "Flaky-link QUIC transport bridge with BBR and adaptive packet duplication for T3 Code";
    homepage = "https://github.com/pingdotgg/t3code";
    license = lib.licenses.mit;
    mainProgram = "t3-quic-bridge";
    platforms = lib.platforms.linux ++ lib.platforms.darwin;
  };
}
