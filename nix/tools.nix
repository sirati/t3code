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
      hash = "382e7f8a496c242fcfa2063d23d7904cb5b0629a6cb059e26548f047511e41ae";
    };
    aarch64-linux = {
      tag = "linux-arm64";
      hash = "47740c479c839dec174bfffccda8207540211c4d33031759fa168472f2fa6420";
    };
    x86_64-darwin = {
      tag = "darwin-x64";
      hash = "ebe87985d5839d0a8e44eadaab59b7beb8c06e5f76edd492c3f00c4859311fc9";
    };
    aarch64-darwin = {
      tag = "darwin-arm64";
      hash = "6c0bb15defe2f5ce840456c1fbb47a9e53a5783ae6a6da0014b73bb81f0d2d20";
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
