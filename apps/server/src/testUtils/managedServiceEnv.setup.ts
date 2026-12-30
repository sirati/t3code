import { SERVICE_LAUNCHER_CONTEXT_ENV } from "../cloud/serviceProtocol.ts";
import { PREVIEW_BROWSER_PATH_ENV } from "../preview/PreviewBrowser.ts";

// Agents inside a managed T3 service or Nix dev shell inherit these; CI has none.
for (const name of [
  "T3CODE_HOME",
  "T3_BOOT_SERVICE_UNIT",
  SERVICE_LAUNCHER_CONTEXT_ENV,
  PREVIEW_BROWSER_PATH_ENV,
]) {
  delete process.env[name];
}
