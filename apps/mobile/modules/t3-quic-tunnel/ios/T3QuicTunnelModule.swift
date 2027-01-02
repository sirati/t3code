import ExpoModulesCore

public final class T3QuicTunnelModule: Module {
  public func definition() -> ModuleDefinition {
    Name("T3QuicTunnel")

    Events("onQuicRpcEvent")

    Function("isAvailable") {
      false
    }

    AsyncFunction("ensureTunnel") { (_: String) -> String? in
      nil
    }

    AsyncFunction("getTunnelStatuses") { (_: Bool?) -> String in
      "[]"
    }

    Function("migrateTunnels") {}

    Function("setRedundancyMode") { (_: String) -> Bool in
      false
    }

    Function("closeAllTunnels") {}

    AsyncFunction("openRpcStream") { (_: String) -> String? in
      nil
    }

    Function("closeRpcStream") { (_: Double) in }
  }
}
