#!/usr/bin/env bash
set -euo pipefail

# Local reproducible Android ARM64 release APK builder for NixOS/Linux.
#
# Compile-time self-update pinning is strictly opt-in via:
#   T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS=papa-nixos-desktop2026.tailb624ab.ts.net
# Leave it unset to produce a standard upstream APK without REQUEST_INSTALL_PACKAGES.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE_DIR="${T3CODE_ANDROID_CACHE_DIR:-$HOME/.cache/t3-android-local}"
ANDROID_SDK="${ANDROID_HOME:-$CACHE_DIR/sdk}"
NDK_DIR="${ANDROID_NDK_HOME:-$ANDROID_SDK/ndk/27.1.12297006}"
GRADLE_HOME_DIR="${GRADLE_USER_HOME:-$CACHE_DIR/gradle}"
SIGNING_DIR="${T3CODE_ANDROID_SIGNING_DIR:-$HOME/.local/share/t3-android-signing}"
KEYSTORE_PATH="${T3CODE_ANDROID_KEYSTORE:-$SIGNING_DIR/release.p12}"
KEYSTORE_PASS_FILE="${T3CODE_ANDROID_KEYSTORE_PASS_FILE:-$SIGNING_DIR/store.pass}"
KEY_ALIAS="${T3CODE_ANDROID_KEY_ALIAS:-t3-local}"
ALLOWED_HOSTS="${T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS:-}"
BASE_VERSION="${T3CODE_ANDROID_BASE_VERSION:-$(node -e '
  const fs = require("node:fs");
  const src = fs.readFileSync(process.argv[1], "utf8");
  const match = src.match(/version:\s*[\s\S]*?`(\d+\.\d+\.\d+)\.\$\{androidVersionCode\}`/);
  if (!match) {
    console.error("Could not extract base version from apps/mobile/app.config.ts");
    process.exit(1);
  }
  process.stdout.write(match[1]);
' "$ROOT_DIR/apps/mobile/app.config.ts")}"
if [[ ! "$BASE_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "Invalid BASE_VERSION '$BASE_VERSION' (expected X.Y.Z)" >&2
  exit 1
fi
VERSION_CODE="${T3CODE_ANDROID_VERSION_CODE:-$(( $(date +%s) / 60 ))}"
VERSION_NAME="${T3CODE_MOBILE_VERSION:-${BASE_VERSION}.${VERSION_CODE}}"
PUBLISH_DIR="${T3CODE_ANDROID_PUBLISH_DIR:-}"
OUT_DIR="${T3CODE_ANDROID_OUT_DIR:-$HOME/Downloads}"
JAVA_HOME_DIR="${JAVA_HOME:-/nix/store/avqpx52zv42hm3sssdbrhkcwf8ifha0z-openjdk-17.0.21.0.3+1}"

if [[ ! -d "$ANDROID_SDK" ]]; then
  echo "Android SDK not found at $ANDROID_SDK" >&2
  exit 1
fi
if [[ ! -d "$NDK_DIR" ]]; then
  echo "Android NDK not found at $NDK_DIR" >&2
  exit 1
fi
if [[ ! -f "$KEYSTORE_PATH" ]]; then
  echo "Signing keystore not found at $KEYSTORE_PATH" >&2
  exit 1
fi
if [[ ! -f "$KEYSTORE_PASS_FILE" ]]; then
  echo "Signing keystore password file not found at $KEYSTORE_PASS_FILE" >&2
  exit 1
fi

KEYSTORE_PASS="$(tr -d '\r\n' < "$KEYSTORE_PASS_FILE")"
NDK_BIN="$NDK_DIR/toolchains/llvm/prebuilt/linux-x86_64/bin"
JNILIBS_DIR="$ROOT_DIR/apps/mobile/modules/t3-quic-tunnel/android/src/main/jniLibs/arm64-v8a"

echo "==> [1/4] Building native Rust QUIC library (t3-quic-mobile) for aarch64-linux-android"
mkdir -p "$JNILIBS_DIR"
(
  cd "$ROOT_DIR/native/quic-bridge"
  nix shell nixpkgs#gcc -c steam-run env \
    CC_aarch64_linux_android="$NDK_BIN/aarch64-linux-android24-clang" \
    AR_aarch64_linux_android="$NDK_BIN/llvm-ar" \
    CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$NDK_BIN/aarch64-linux-android24-clang" \
    cargo build --release --target aarch64-linux-android -p t3-quic-mobile
)
cp "$ROOT_DIR/native/quic-bridge/target/aarch64-linux-android/release/libt3_quic_mobile.so" \
  "$JNILIBS_DIR/libt3_quic_mobile.so"
ls -lh "$JNILIBS_DIR/libt3_quic_mobile.so"

echo "==> [2/4] Running Expo prebuild (versionName=$VERSION_NAME, versionCode=$VERSION_CODE, allowedHosts=${ALLOWED_HOSTS:-<disabled>})"
(
  cd "$ROOT_DIR/apps/mobile"
  APP_VARIANT=production \
  EXPO_NO_GIT_STATUS=1 \
  T3CODE_MOBILE_UPDATES_ENABLED=0 \
  T3CODE_MOBILE_VERSION="$VERSION_NAME" \
  T3CODE_ANDROID_VERSION_CODE="$VERSION_CODE" \
  T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS="$ALLOWED_HOSTS" \
    nix develop "$ROOT_DIR" -c pnpm exec expo prebuild --clean --platform android
)

echo "==> [3/4] Assembling signed ARM64 release APK"
(
  cd "$ROOT_DIR/apps/mobile/android"
  # Inject release signing config cleanly for local build.
  if ! grep -q "T3_LOCAL_STORE_FILE" app/build.gradle; then
    node -e '
      const fs = require("node:fs");
      let gradle = fs.readFileSync("app/build.gradle", "utf8");
      const target = "        debug {\n";
      const releaseConfig = `        release {\n            storeFile file(System.getenv("T3_LOCAL_STORE_FILE"))\n            storePassword System.getenv("T3_LOCAL_STORE_PASS")\n            keyAlias System.getenv("T3_LOCAL_KEY_ALIAS")\n            keyPassword System.getenv("T3_LOCAL_STORE_PASS")\n            storeType "PKCS12"\n        }\n`;
      if (!gradle.includes("signingConfigs {")) throw new Error("signingConfigs block not found");
      gradle = gradle.replace(target, releaseConfig + target);
      gradle = gradle.replace(/signingConfig signingConfigs\.debug(\s*\n\s*def enableShrinkResources)/, "signingConfig signingConfigs.release$1");
      fs.writeFileSync("app/build.gradle", gradle);
    '
  fi
  steam-run env \
    JAVA_HOME="$JAVA_HOME_DIR" \
    ANDROID_HOME="$ANDROID_SDK" \
    ANDROID_SDK_ROOT="$ANDROID_SDK" \
    GRADLE_USER_HOME="$GRADLE_HOME_DIR" \
    APP_VARIANT=production \
    T3CODE_MOBILE_UPDATES_ENABLED=0 \
    T3CODE_MOBILE_VERSION="$VERSION_NAME" \
    T3CODE_ANDROID_VERSION_CODE="$VERSION_CODE" \
    T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS="$ALLOWED_HOSTS" \
    T3_LOCAL_STORE_FILE="$KEYSTORE_PATH" \
    T3_LOCAL_STORE_PASS="$KEYSTORE_PASS" \
    T3_LOCAL_KEY_ALIAS="$KEY_ALIAS" \
    PATH="$JAVA_HOME_DIR/bin:$PATH" \
    ./gradlew :app:assembleRelease -PreactNativeArchitectures=arm64-v8a --no-daemon
)

BUILT_APK="$ROOT_DIR/apps/mobile/android/app/build/outputs/apk/release/app-release.apk"
if [[ ! -f "$BUILT_APK" ]]; then
  echo "Expected APK not found at $BUILT_APK" >&2
  exit 1
fi

OUT_NAME="T3-Code-${VERSION_NAME}-arm64.apk"
mkdir -p "$OUT_DIR"
cp "$BUILT_APK" "$OUT_DIR/$OUT_NAME"
SHA256="$(sha256sum "$BUILT_APK" | awk '{print $1}')"
SIZE_BYTES="$(stat -c %s "$BUILT_APK")"
BUILT_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "==> [4/4] Built $OUT_DIR/$OUT_NAME ($SIZE_BYTES bytes, sha256=$SHA256)"

if [[ -n "$PUBLISH_DIR" ]]; then
  mkdir -p "$PUBLISH_DIR"
  cp "$BUILT_APK" "$PUBLISH_DIR/latest.apk.tmp"
  mv "$PUBLISH_DIR/latest.apk.tmp" "$PUBLISH_DIR/latest.apk"
  cat > "$PUBLISH_DIR/latest.json.tmp" <<JSON
{
  "packageName": "com.t3tools.t3code",
  "versionCode": ${VERSION_CODE},
  "versionName": "${VERSION_NAME}",
  "sha256": "${SHA256}",
  "sizeBytes": ${SIZE_BYTES},
  "builtAt": "${BUILT_AT}",
  "fileName": "${OUT_NAME}"
}
JSON
  mv "$PUBLISH_DIR/latest.json.tmp" "$PUBLISH_DIR/latest.json"
  echo "==> Published update to $PUBLISH_DIR/latest.apk + latest.json"
fi
