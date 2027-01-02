{
  pkgs,
  lib ? pkgs.lib,
  stdenv ? pkgs.stdenv,
  unit2nix,
  src,
  resolvedJson ? null,
  rustToolchain ? null,
  extraEnv ? { },
  extraCrateOverrides ? { },
}:
let
  targetTriple = stdenv.hostPlatform.rust.rustcTarget;
  defaultPlans = {
    "x86_64-unknown-linux-gnu" = ../native/quic-bridge/build-plan.json;
    "aarch64-apple-darwin" = ../native/quic-bridge/build-plan-aarch64-apple-darwin.json;
  };
  planPath = if resolvedJson != null then resolvedJson else defaultPlans.${targetTriple} or null;

  # Accept either a repo-root source containing native/quic-bridge or the
  # native/quic-bridge workspace directory directly.
  workspaceSrc =
    let
      nested = src + "/native/quic-bridge";
    in
    if builtins.pathExists (nested + "/Cargo.toml") then nested else src;

  isCross = stdenv.hostPlatform != stdenv.buildPlatform;
  buildPkgs = pkgs.buildPackages;
  targetPkgs =
    if isCross then
      pkgs
      // {
        inherit stdenv;
        buildPackages = buildPkgs;
      }
    else
      pkgs;

  buildFromUnitGraph = import "${unit2nix}/lib/build-from-unit-graph.nix";

  mkBuildRustCrate =
    p:
    let
      isTargetCross = p.stdenv.hostPlatform != p.stdenv.buildPlatform;
      overrideArgs = {
        stdenv = p.stdenv;
      }
      // lib.optionalAttrs (rustToolchain != null) {
        rustc = rustToolchain;
        cargo = rustToolchain;
      }
      // lib.optionalAttrs (isTargetCross && p.stdenv.hostPlatform.isDarwin) {
        # On Linux-to-Darwin cross builds, pkgs.libiconv is Linux glibc; the
        # Apple SDK in stdenv.cc already supplies libiconv.
        libiconv = null;
      };
    in
    if isTargetCross then
      lib.makeOverridable (
        args:
        let
          b = p.buildRustCrate.override (overrideArgs // args);
        in
        crate:
        b (
          crate
          // extraEnv
          // {
            dontStrip = true;
            dontPatchShebangs = true;
          }
        )
      ) { }
    else
      p.buildRustCrate.override overrideArgs;

  defaultExtraCrateOverrides = {
    # Rust-internal links key; actual native build lives in aws-lc-sys.
    aws-lc-rs = _attrs: { };
    # Build bundled AWS-LC statically instead of nixpkgs' system aws-lc
    # override (required for cross-builds and a self-contained .node).
    aws-lc-sys = _attrs: {
      nativeBuildInputs = [
        buildPkgs.cmake
        buildPkgs.perl
      ];
      dontUseCmakeConfigure = true;
    };
    # Build bundled zstd statically via cc without pkg-config or libclang.
    zstd-sys = _attrs: {
      LIBZSTD_NO_PKG_CONFIG = "1";
    };
  };
in
if planPath == null then
  null
else
  buildFromUnitGraph {
    pkgs = targetPkgs;
    src = workspaceSrc;
    resolvedJson = planPath;
    buildRustCrateForPkgs = mkBuildRustCrate;
    extraCrateOverrides = defaultExtraCrateOverrides // extraCrateOverrides;
    # Cargo uses aarch64-apple-darwin while nixpkgs sets arm64-apple-darwin
    # in hostPlatform.config; targetTriple selection above validates the plan.
    skipTargetCheck = true;
  }
