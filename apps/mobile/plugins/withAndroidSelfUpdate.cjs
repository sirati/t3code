const fs = require("node:fs");
const path = require("node:path");
const { withAndroidManifest, withDangerousMod } = require("expo/config-plugins");

const ALLOWED_HOST_PATTERN = /^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?$/;

function parseAllowedHosts(rawValue) {
  if (!rawValue || typeof rawValue !== "string") return [];
  const hosts = rawValue
    .split(/[,\s]+/)
    .map((entry) => entry.trim().toLowerCase().replace(/\.+$/, ""))
    .filter((entry) => entry.length > 0);
  const unique = [];
  for (const host of hosts) {
    if (!ALLOWED_HOST_PATTERN.test(host)) {
      throw new Error(
        `Invalid T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS entry "${host}". Expected a plain hostname without scheme, port, or wildcard.`,
      );
    }
    if (!unique.includes(host)) unique.push(host);
  }
  return unique;
}

const FILE_PATHS_XML = `<?xml version="1.0" encoding="utf-8"?>
<paths xmlns:android="http://schemas.android.com/apk/res/android">
  <files-path name="t3_updates_files" path="t3-updates/" />
  <cache-path name="t3_updates" path="t3-updates/" />
</paths>
`;

function escapeXml(value) {
  return value
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function withSelfUpdateManifest(config) {
  return withAndroidManifest(config, (nextConfig) => {
    const manifest = nextConfig.modResults.manifest;
    manifest["uses-permission"] ??= [];
    const hasInstallPermission = manifest["uses-permission"].some(
      (entry) => entry.$?.["android:name"] === "android.permission.REQUEST_INSTALL_PACKAGES",
    );
    if (!hasInstallPermission) {
      manifest["uses-permission"].push({
        $: { "android:name": "android.permission.REQUEST_INSTALL_PACKAGES" },
      });
    }

    const application = manifest.application?.[0];
    if (application == null) {
      throw new Error("AndroidManifest.xml is missing the application element.");
    }
    application.provider ??= [];
    const authority = "${applicationId}.t3selfupdate.fileprovider";
    const existing = application.provider.some(
      (entry) => entry.$?.["android:authorities"] === authority,
    );
    if (!existing) {
      application.provider.push({
        $: {
          "android:name": "androidx.core.content.FileProvider",
          "android:authorities": authority,
          "android:exported": "false",
          "android:grantUriPermissions": "true",
        },
        "meta-data": [
          {
            $: {
              "android:name": "android.support.FILE_PROVIDER_PATHS",
              "android:resource": "@xml/t3_self_update_file_paths",
            },
          },
        ],
      });
    }
    return nextConfig;
  });
}

function withSelfUpdateResources(config, allowedHosts) {
  return withDangerousMod(config, [
    "android",
    async (nextConfig) => {
      const resRoot = path.join(
        nextConfig.modRequest.platformProjectRoot,
        "app",
        "src",
        "main",
        "res",
      );
      const xmlDir = path.join(resRoot, "xml");
      const valuesDir = path.join(resRoot, "values");
      fs.mkdirSync(xmlDir, { recursive: true });
      fs.mkdirSync(valuesDir, { recursive: true });

      fs.writeFileSync(path.join(xmlDir, "t3_self_update_file_paths.xml"), FILE_PATHS_XML);
      const hostsValue = escapeXml(allowedHosts.join(","));
      const valuesXml = `<?xml version="1.0" encoding="utf-8"?>
<resources>
  <string name="t3_self_update_allowed_hosts" translatable="false">${hostsValue}</string>
</resources>
`;
      fs.writeFileSync(path.join(valuesDir, "t3_self_update.xml"), valuesXml);
      return nextConfig;
    },
  ]);
}

module.exports = function withAndroidSelfUpdate(config, options = {}) {
  const allowedHosts = parseAllowedHosts(
    options.allowedHosts ?? process.env.T3CODE_ANDROID_SELF_UPDATE_ALLOWED_HOSTS ?? "",
  );
  if (allowedHosts.length === 0) {
    return config;
  }
  return withSelfUpdateResources(withSelfUpdateManifest(config), allowedHosts);
};

module.exports.parseAllowedHosts = parseAllowedHosts;
