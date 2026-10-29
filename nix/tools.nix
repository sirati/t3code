{ pkgs }:
let
  inherit (pkgs)
    lib
    stdenv
    fetchurl
    autoPatchelfHook
    ;
  system = stdenv.hostPlatform.system;
  nodeVersion = (lib.importJSON ../package.json).engines.node;
  pnpmVersion = lib.removePrefix "pnpm@" (lib.importJSON ../package.json).packageManager;
  nodeSources = {
    x86_64-linux = {
      tag = "linux-x64";
      hash = "9d71dc178e15eb59247e7acfc863b1ad501d0c8feffbec81ff775d43cfb0e8f1";
    };
    aarch64-linux = {
      tag = "linux-arm64";
      hash = "99064162db575e6a4cf77a6c34ea278b41d535808078766ec6ebd833915e872b";
    };
    x86_64-darwin = {
      tag = "darwin-x64";
      hash = "01aaf60d9c3b1c31f455775aa9d5412505b1de6298e50ce1d5d9adb3f2076b1a";
    };
    aarch64-darwin = {
      tag = "darwin-arm64";
      hash = "57b68150e469154b550b3c7cc37311c53daeeb8517641d601e40c53e4c8ce26a";
    };
  };
  nodeSource = nodeSources.${system};
  pnpmSource = (lib.importJSON ./pnpm-sources.json).${system};
  nodejs = stdenv.mkDerivation {
    pname = "t3code-nodejs";
    version = nodeVersion;
    src = fetchurl {
      url = "https://nodejs.org/dist/v${nodeVersion}/node-v${nodeVersion}-${nodeSource.tag}.tar.xz";
      sha256 = nodeSource.hash;
    };
    nativeBuildInputs = [ pkgs.makeWrapper ];
    buildInputs = lib.optionals stdenv.hostPlatform.isLinux [ stdenv.cc.cc.lib ];
    dontBuild = true;
    dontStrip = true;
    dontPatchELF = true;
    installPhase = ''
      mkdir -p "$out"
      cp -a . "$out/"
      ${lib.optionalString stdenv.hostPlatform.isLinux ''
        # Sorting this upstream ELF's program headers makes the dynamic loader crash.
        patchelf --no-sort \
          --set-interpreter "$(cat "$NIX_CC/nix-support/dynamic-linker")" \
          --set-rpath ${lib.makeLibraryPath [ stdenv.cc.cc.lib ]} "$out/bin/node"
      ''}
      PATH="$out/bin:$PATH" patchShebangs "$out/lib/node_modules"
    '';
    passthru = {
      python = pkgs.python3;
    };
    meta = {
      license = lib.licenses.mit;
      platforms = builtins.attrNames nodeSources;
      mainProgram = "node";
    };
  };
  pnpm = stdenv.mkDerivation {
    pname = "t3code-pnpm";
    version = pnpmVersion;
    src = fetchurl pnpmSource;
    nativeBuildInputs = lib.optionals stdenv.hostPlatform.isLinux [ autoPatchelfHook ];
    buildInputs = lib.optionals stdenv.hostPlatform.isLinux [ stdenv.cc.cc.lib ];
    dontBuild = true;
    installPhase = ''
      install -Dm755 pnpm "$out/bin/pnpm"
      cp -r ${
        pkgs.fetchurl {
          url = "https://registry.npmjs.org/pnpm/-/pnpm-${pnpmVersion}.tgz";
          hash = "sha512-W05eCOcD3LyL/gkedH0c9ws0Sdlto5E3sFDLSQTz6qTOPPnkX7CaMpCmTwPY6LNw+VuQ75qTf9APs5+DNINFqQ==";
        }
      } pnpm.tgz
      tar xf pnpm.tgz
      mkdir -p "$out/dist"
      cp -r package/dist/node-gyp-bin package/dist/node_modules "$out/dist/"
      ln -s pnpm "$out/bin/pn"
    '';
    passthru = {
      nodejs-slim = pkgs.nodejs-slim;
      majorVersion = lib.versions.major pnpmVersion;
    };
    meta = {
      license = lib.licenses.mit;
      platforms = builtins.attrNames nodeSources;
      mainProgram = "pnpm";
    };
  };
in
{
  inherit nodejs pnpm;
}
