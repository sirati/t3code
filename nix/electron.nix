{
  lib,
  stdenv,
  fetchurl,
  electron_44-bin ? null,
  unzip,
  makeWrapper,
}:
let
  version = (lib.importJSON ../apps/desktop/package.json).dependencies.electron;
  sources = {
    x86_64-linux = {
      tag = "linux-x64";
      hash = "sha256-TNDzrnocld3gMgaBYoAjgE9Wvu1bfRCcWGlk4mfcmTY=";
    };
    aarch64-linux = {
      tag = "linux-arm64";
      hash = "sha256-kJ6yODgbGTwkk/lGmJ1in540lv+/soEUu8YrCiVGFp0=";
    };
    x86_64-darwin = {
      tag = "darwin-x64";
      hash = "sha256-k1Ft5XBEWkEYNWF9BzdXHXbDKwkZGPbjf786YUG6iMo=";
    };
    aarch64-darwin = {
      tag = "darwin-arm64";
      hash = "sha256-Wk3G3pVN12cEgVm4NprrVk4/41/7aI0DIAlNeRoNGHw=";
    };
  };
  source = sources.${stdenv.hostPlatform.system};
  src = fetchurl {
    url = "https://github.com/electron/electron/releases/download/v${version}/electron-v${version}-${source.tag}.zip";
    hash = source.hash;
  };
in
if stdenv.hostPlatform.isLinux then
  electron_44-bin.overrideAttrs { inherit version src; }
else
  stdenv.mkDerivation {
    pname = "t3code-electron";
    inherit version src;
    nativeBuildInputs = [
      unzip
      makeWrapper
    ];
    dontUnpack = true;
    dontBuild = true;
    installPhase = ''
      mkdir -p "$out/Applications"
      unzip -q "$src" -d "$out/Applications"
      makeWrapper "$out/Applications/Electron.app/Contents/MacOS/Electron" "$out/bin/electron"
    '';
    meta = {
      license = lib.licenses.mit;
      platforms = builtins.attrNames sources;
      mainProgram = "electron";
    };
  }
