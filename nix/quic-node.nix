{
  lib,
  rustPlatform,
  stdenv,
  cmake,
  perl,
  src,
}:
let
  arch = if stdenv.hostPlatform.isAarch64 then "arm64" else "x64";
  platform = if stdenv.hostPlatform.isDarwin then "darwin-${arch}" else "linux-${arch}-gnu";
  library = if stdenv.hostPlatform.isDarwin then "libt3_quic_node.dylib" else "libt3_quic_node.so";
  addonName = "t3-quic-node.${platform}.node";
in
rustPlatform.buildRustPackage {
  pname = "t3code-quic-node";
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
    "t3-quic-node"
  ];
  doCheck = false; # Node-API requires a JavaScript runtime; verified in Node.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out/lib"
    install -m755 "target/${stdenv.hostPlatform.rust.rustcTarget}/release/${library}" "$out/lib/${addonName}"
    runHook postInstall
  '';
  passthru = {
    inherit addonName;
  };
  meta = {
    description = "In-process Rust Node-API QUIC flaky-link client module for T3 Code Desktop";
    homepage = "https://github.com/pingdotgg/t3code";
    license = lib.licenses.mit;
    platforms = lib.platforms.linux ++ lib.platforms.darwin;
  };
}
