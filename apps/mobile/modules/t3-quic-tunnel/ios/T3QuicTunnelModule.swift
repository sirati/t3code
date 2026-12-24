import ExpoModulesCore
import Network

public final class T3QuicTunnelModule: Module {
  private var pathMonitor: NWPathMonitor?

  public func definition() -> ModuleDefinition {
    Name("T3QuicTunnel")

    Events("onQuicRpcEvent")

    OnCreate {
      let monitor = NWPathMonitor()
      monitor.pathUpdateHandler = { _ in
        // Native C-FFI `t3_quic_migrate_all()` hooks in here once libt3_quic_mobile.a is linked.
      }
      monitor.start(queue: DispatchQueue(label: "com.t3tools.quic.handover"))
      self.pathMonitor = monitor
    }

    OnDestroy {
      self.pathMonitor?.cancel()
      self.pathMonitor = nil
    }

    Function("isAvailable") {
      false
    }

    AsyncFunction("ensureTunnel") { (_: String) -> String? in
      nil
    }

    AsyncFunction("getTunnelStatuses") {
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
