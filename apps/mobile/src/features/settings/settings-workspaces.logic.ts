import type {
  AuthClientMetadataDeviceType,
  EnvironmentId,
  T3WorkspaceProfileId,
} from "@t3tools/contracts";

export interface ConnectedEnvironmentWorkspaceDefault {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceName: string;
  readonly writable: boolean;
}

export function clientDeviceSymbol(
  deviceType: AuthClientMetadataDeviceType,
): "iphone" | "desktopcomputer" | "robot" | "globe" {
  switch (deviceType) {
    case "mobile":
    case "tablet":
      return "iphone";
    case "desktop":
      return "desktopcomputer";
    case "bot":
      return "robot";
    case "unknown":
      return "globe";
  }
}
