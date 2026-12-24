package expo.modules.t3quictunnel

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import org.json.JSONObject
import java.net.URI
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

class T3QuicTunnelModule : Module() {
  private var networkCallback: ConnectivityManager.NetworkCallback? = null

  companion object {
    private val nativeLoaded = AtomicBoolean(false)
    private val localPortToRemoteHost = ConcurrentHashMap<Int, String>()
    private val remoteHostToLocalUrl = ConcurrentHashMap<String, String>()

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
    @JvmStatic external fun nativeSetDisabledClasses(classesJson: String): Boolean
    @JvmStatic external fun nativeCloseAllTunnels()
    @JvmStatic external fun nativeDownloadFileToPath(requestJson: String): String?
    @JvmStatic external fun nativeGetDownloadProgress(destPath: String): String?
    @JvmStatic external fun nativeTakeTransferProfile(transferId: String): String?
    @JvmStatic external fun nativeUploadFileFromPath(requestJson: String): String?
    @JvmStatic external fun nativeFetchBulkBatch(requestJson: String): String?
    @JvmStatic external fun nativeSetRpcEventHandler(handler: Any?): Boolean
    @JvmStatic external fun nativeOpenRpcStream(requestJson: String): String?
    @JvmStatic external fun nativeCloseRpcStream(streamId: Long)

    @JvmStatic
    fun isNativeLoaded(): Boolean = nativeLoaded.get()

    @JvmStatic
    fun downloadFileDirectToPath(
      remoteHost: String,
      path: String,
      destPath: String,
      headers: Map<String, String> = emptyMap(),
      priority: Int = 2,
    ): JSONObject? {
      if (!nativeLoaded.get()) return null
      val headersJson = JSONObject()
      for ((k, v) in headers) {
        headersJson.put(k, v)
      }
      val requestJson = JSONObject()
        .put("remoteHost", remoteHost)
        .put("path", path)
        .put("destPath", destPath)
        .put("headers", headersJson)
        .put("priority", priority)
        .toString()
      val raw = nativeDownloadFileToPath(requestJson) ?: return null
      return try {
        JSONObject(raw)
      } catch (_: Exception) {
        null
      }
    }

    @JvmStatic
    fun getDownloadProgress(destPath: String): JSONObject? {
      if (!nativeLoaded.get()) return null
      val raw = nativeGetDownloadProgress(destPath) ?: return null
      return try {
        JSONObject(raw)
      } catch (_: Exception) {
        null
      }
    }

    @JvmStatic
    fun takeTransferProfile(transferId: String): JSONObject? {
      if (!nativeLoaded.get()) return null
      val raw = nativeTakeTransferProfile(transferId) ?: return null
      return try {
        JSONObject(raw)
      } catch (_: Exception) {
        null
      }
    }

    @JvmStatic
    fun remoteHostForLocalPort(port: Int): String? = localPortToRemoteHost[port]

    @JvmStatic
    fun localBaseUrlForRemoteHost(host: String): String? =
      remoteHostToLocalUrl[host.trim().lowercase(Locale.ROOT)]

    private fun recordTunnelMapping(requestJson: String, responseJson: String) {
      try {
        val req = JSONObject(requestJson)
        val res = JSONObject(responseJson)
        val remoteHost = req.optString("remoteHost", "").trim().lowercase(Locale.ROOT)
        val localHttpBaseUrl = res.optString("localHttpBaseUrl", "").trim()
        if (remoteHost.isEmpty() || localHttpBaseUrl.isEmpty()) return
        val uri = URI(localHttpBaseUrl)
        val port = uri.port
        if (uri.host == "127.0.0.1" && port > 0) {
          localPortToRemoteHost[port] = remoteHost
          remoteHostToLocalUrl[remoteHost] = localHttpBaseUrl.trimEnd('/')
        }
      } catch (_: Exception) {
        // Ignore malformed mapping payloads; verification simply fails closed.
      }
    }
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

  @Suppress("unused")
  fun onNativeRpcEvent(eventJson: String) {
    try {
      sendEvent("onQuicRpcEvent", mapOf("payload" to eventJson))
    } catch (_: Exception) {
      // Ignore event delivery errors during module teardown.
    }
  }

  override fun definition() = ModuleDefinition {
    Name("T3QuicTunnel")

    Events("onQuicRpcEvent")

    OnCreate {
      registerHandoverMonitor()
      if (nativeLoaded.get()) {
        nativeSetRpcEventHandler(this@T3QuicTunnelModule)
      }
    }

    OnDestroy {
      if (nativeLoaded.get()) {
        nativeSetRpcEventHandler(null)
      }
      unregisterHandoverMonitor()
      localPortToRemoteHost.clear()
      remoteHostToLocalUrl.clear()
      if (nativeLoaded.get()) {
        nativeCloseAllTunnels()
      }
    }

    Function("isAvailable") {
      nativeLoaded.get()
    }

    AsyncFunction("ensureTunnel") { requestJson: String ->
      if (!nativeLoaded.get()) {
        null
      } else {
        val result = nativeEnsureTunnel(requestJson)
        if (result != null) {
          recordTunnelMapping(requestJson, result)
        }
        result
      }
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

    Function("setDisabledClasses") { classesJson: String ->
      if (nativeLoaded.get()) nativeSetDisabledClasses(classesJson) else false
    }

    Function("closeAllTunnels") {
      localPortToRemoteHost.clear()
      remoteHostToLocalUrl.clear()
      if (nativeLoaded.get()) {
        nativeCloseAllTunnels()
      }
    }

    AsyncFunction("downloadFileToPath") { requestJson: String ->
      if (!nativeLoaded.get()) null else nativeDownloadFileToPath(requestJson)
    }

    AsyncFunction("uploadFileFromPath") { requestJson: String ->
      if (!nativeLoaded.get()) null else nativeUploadFileFromPath(requestJson)
    }

    AsyncFunction("fetchBulkBatch") { requestJson: String ->
      if (!nativeLoaded.get()) null else nativeFetchBulkBatch(requestJson)
    }

    AsyncFunction("openRpcStream") { requestJson: String ->
      if (!nativeLoaded.get()) null else nativeOpenRpcStream(requestJson)
    }

    Function("closeRpcStream") { streamId: Double ->
      if (nativeLoaded.get() && streamId >= 0.0) {
        nativeCloseRpcStream(streamId.toLong())
      }
    }
  }
}
