package expo.modules.t3quictunnel

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import java.util.concurrent.atomic.AtomicBoolean

class T3QuicTunnelModule : Module() {
  private var networkCallback: ConnectivityManager.NetworkCallback? = null

  companion object {
    private val nativeLoaded = AtomicBoolean(false)

    init {
      try {
        System.loadLibrary("t3_quic_mobile")
        nativeLoaded.set(true)
      } catch (_: UnsatisfiedLinkError) {
        nativeLoaded.set(false)
      }
    }

    @JvmStatic external fun nativeEnsureTunnel(requestJson: String): String?
    @JvmStatic external fun nativeGetTunnelStatuses(): String
    @JvmStatic external fun nativeMigrateTunnels()
    @JvmStatic external fun nativeSetRedundancyMode(mode: String): Boolean
    @JvmStatic external fun nativeCloseAllTunnels()
  }

  private fun registerHandoverMonitor() {
    if (!nativeLoaded.get() || networkCallback != null) return
    val context = appContext.reactContext ?: return
    val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
    val callback = object : ConnectivityManager.NetworkCallback() {
      override fun onAvailable(network: Network) {
        if (nativeLoaded.get()) {
          nativeMigrateTunnels()
        }
      }

      override fun onCapabilitiesChanged(network: Network, caps: NetworkCapabilities) {
        if (nativeLoaded.get()) {
          nativeMigrateTunnels()
        }
      }
    }
    try {
      val request = NetworkRequest.Builder()
        .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
        .build()
      cm.registerNetworkCallback(request, callback)
      networkCallback = callback
    } catch (_: SecurityException) {
      // Missing ACCESS_NETWORK_STATE; Rust core still polls OS routes periodically.
    }
  }

  private fun unregisterHandoverMonitor() {
    val cb = networkCallback ?: return
    networkCallback = null
    val context = appContext.reactContext ?: return
    val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
    try {
      cm.unregisterNetworkCallback(cb)
    } catch (_: IllegalArgumentException) {
      // Already unregistered.
    }
  }

  override fun definition() = ModuleDefinition {
    Name("T3QuicTunnel")

    OnCreate {
      registerHandoverMonitor()
    }

    OnDestroy {
      unregisterHandoverMonitor()
      if (nativeLoaded.get()) {
        nativeCloseAllTunnels()
      }
    }

    Function("isAvailable") {
      nativeLoaded.get()
    }

    AsyncFunction("ensureTunnel") { requestJson: String ->
      if (!nativeLoaded.get()) null else nativeEnsureTunnel(requestJson)
    }

    AsyncFunction("getTunnelStatuses") {
      if (!nativeLoaded.get()) "[]" else nativeGetTunnelStatuses()
    }

    Function("migrateTunnels") {
      if (nativeLoaded.get()) {
        nativeMigrateTunnels()
      }
    }

    Function("setRedundancyMode") { mode: String ->
      if (nativeLoaded.get()) nativeSetRedundancyMode(mode) else false
    }

    Function("closeAllTunnels") {
      if (nativeLoaded.get()) {
        nativeCloseAllTunnels()
      }
    }
  }
}
