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
      hash = "sha256-oNmfPXU5Z7chJl7N1tU85Xh3YErdnmPjRVWaIuXSi/I=";
    };
    aarch64-linux = {
      tag = "linux-arm64";
      hash = "sha256-qcVeRF7mKDZ0Oc5+lY2K05EgfU+oH3umMcDu3e2eFH4=";
    };
    x86_64-darwin = {
      tag = "darwin-x64";
      hash = "sha256-9T5NHms0figS6MFunwdz2L7zY5XNh44Ud+e7p4JfXOE=";
    };
    aarch64-darwin = {
      tag = "darwin-arm64";
      hash = "sha256-7BOJpC5HiGF1bX1dP/V8Mq6RupJdNk1uPfFxn971bKY=";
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
