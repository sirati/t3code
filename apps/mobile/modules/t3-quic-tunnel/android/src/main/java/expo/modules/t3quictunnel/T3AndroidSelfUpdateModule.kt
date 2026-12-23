package expo.modules.t3quictunnel

import android.content.Context
import android.content.Intent
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.provider.Settings
import android.util.Log
import androidx.core.content.FileProvider
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.net.HttpURLConnection
import java.net.URI
import java.net.URL
import java.security.MessageDigest
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean

class T3AndroidSelfUpdateModule : Module() {
  companion object {
    private const val ALLOWED_HOSTS_RESOURCE = "t3_self_update_allowed_hosts"
    private const val UPDATES_SUBDIR = "t3-updates"
    private const val DOWNLOAD_FILE_NAME = "update.apk"
    private const val PARTIAL_FILE_NAME = "update.apk.part"
    private const val METADATA_FILE_NAME = "cached-update.json"
    private const val METADATA_TEMP_FILE_NAME = "cached-update.json.tmp"
    private const val CONNECT_TIMEOUT_MS = 15_000
    private const val READ_TIMEOUT_MS = 120_000
    private val ALLOWED_APK_PATHS = setOf("/api/mobile/android/apk", "/android.apk")
    private val SHA256_HEX_REGEX = Regex("^[0-9a-fA-F]{64}$")
    private val downloadLock = Any()
  }

  private data class CachedUpdateMeta(
    val versionCode: Long,
    val versionName: String,
    val sha256: String,
    val sizeBytes: Long,
    val originHost: String,
    val transport: String,
    val downloadedAtMs: Long,
    val goodputMbps: Double,
  ) {
    fun toJson(): JSONObject =
      JSONObject()
        .put("versionCode", versionCode)
        .put("versionName", versionName)
        .put("sha256", sha256)
        .put("sizeBytes", sizeBytes)
        .put("originHost", originHost)
        .put("transport", transport)
        .put("downloadedAtMs", downloadedAtMs)
        .apply {
          if (goodputMbps > 0.0) {
            put("goodputMbps", goodputMbps)
          }
        }
  }

  private data class VerifiedApk(
    val sha256: String,
    val versionCode: Long,
    val versionName: String,
    val sizeBytes: Long,
  )

  private data class DownloadOutcome(
    val status: String,
    val meta: CachedUpdateMeta,
  )

  private fun readAllowedHosts(context: Context): List<String> {
    val resId = context.resources.getIdentifier(ALLOWED_HOSTS_RESOURCE, "string", context.packageName)
    if (resId == 0) return emptyList()
    val raw = try {
      context.resources.getString(resId)
    } catch (_: Exception) {
      ""
    }
    return raw
      .split(',', ' ', '\n', '\t')
      .map { it.trim().lowercase(Locale.ROOT).trimEnd('.') }
      .filter { it.isNotEmpty() && !it.contains('*') && !it.contains('/') }
      .distinct()
  }

  private fun persistentUpdatesDir(context: Context): File {
    val legacyCacheDir = File(context.cacheDir, UPDATES_SUBDIR)
    if (legacyCacheDir.exists()) {
      try {
        legacyCacheDir.deleteRecursively()
      } catch (_: Exception) {
        // Best-effort cleanup of pre-persistence cache directory.
      }
    }
    return File(context.filesDir, UPDATES_SUBDIR).apply { mkdirs() }
  }

  @Suppress("DEPRECATION")
  private fun installedPackageInfo(context: Context): PackageInfo? {
    return try {
      val pm = context.packageManager
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
        pm.getPackageInfo(
          context.packageName,
          PackageManager.PackageInfoFlags.of(PackageManager.GET_SIGNING_CERTIFICATES.toLong()),
        )
      } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
        pm.getPackageInfo(context.packageName, PackageManager.GET_SIGNING_CERTIFICATES)
      } else {
        pm.getPackageInfo(context.packageName, PackageManager.GET_SIGNATURES)
      }
    } catch (_: Exception) {
      null
    }
  }

  @Suppress("DEPRECATION")
  private fun archivePackageInfo(context: Context, apkPath: String): PackageInfo? {
    val pm = context.packageManager
    return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
      pm.getPackageArchiveInfo(
        apkPath,
        PackageManager.PackageInfoFlags.of(PackageManager.GET_SIGNING_CERTIFICATES.toLong()),
      )
    } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
      pm.getPackageArchiveInfo(apkPath, PackageManager.GET_SIGNING_CERTIFICATES)
    } else {
      pm.getPackageArchiveInfo(apkPath, PackageManager.GET_SIGNATURES)
    }
  }

  @Suppress("DEPRECATION")
  private fun extractVersionCode(info: PackageInfo): Long {
    return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
      info.longVersionCode
    } else {
      info.versionCode.toLong()
    }
  }

  @Suppress("DEPRECATION")
  private fun signingCertDigests(info: PackageInfo): Set<String> {
    val signatures = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
      val signingInfo = info.signingInfo ?: return emptySet()
      if (signingInfo.hasMultipleSigners()) {
        signingInfo.apkContentsSigners
      } else {
        signingInfo.signingCertificateHistory
      }
    } else {
      info.signatures
    } ?: return emptySet()

    val result = mutableSetOf<String>()
    for (sig in signatures) {
      val digest = MessageDigest.getInstance("SHA-256").digest(sig.toByteArray())
      result.add(digest.joinToString("") { "%02x".format(it) })
    }
    return result
  }

  private fun canRequestInstalls(context: Context): Boolean {
    return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
      context.packageManager.canRequestPackageInstalls()
    } else {
      true
    }
  }

  private fun openInstallPermissionSettingsInternal(context: Context): Boolean {
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return true
    val intent = Intent(
      Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
      Uri.parse("package:${context.packageName}"),
    ).apply {
      addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
    }
    context.startActivity(intent)
    return true
  }

  private fun computeFileSha256(file: File): String {
    val digest = MessageDigest.getInstance("SHA-256")
    BufferedInputStream(FileInputStream(file), 65_536).use { input ->
      val buffer = ByteArray(65_536)
      while (true) {
        val read = input.read(buffer)
        if (read <= 0) break
        digest.update(buffer, 0, read)
      }
    }
    return digest.digest().joinToString("") { "%02x".format(it) }
  }

  private fun verifyApkFile(
    context: Context,
    apkFile: File,
    expectedSha256: String?,
    expectedVersionCode: Long,
    precomputedSha256: String? = null,
  ): VerifiedApk {
    if (!apkFile.isFile || apkFile.length() <= 0L) {
      throw IllegalStateException("APK file is missing or empty.")
    }
    val actualSha256 = precomputedSha256 ?: computeFileSha256(apkFile)
    if (!expectedSha256.isNullOrBlank() && actualSha256 != expectedSha256) {
      throw IllegalStateException(
        "APK SHA-256 mismatch (expected ${expectedSha256.take(12)}, got ${actualSha256.take(12)}).",
      )
    }

    val installedInfo = installedPackageInfo(context)
      ?: throw IllegalStateException("Could not read installed app package metadata.")
    val archiveInfo = archivePackageInfo(context, apkFile.absolutePath)
      ?: throw IllegalStateException("Downloaded file is not a valid Android APK.")

    if (archiveInfo.packageName != context.packageName) {
      throw IllegalStateException(
        "APK package name mismatch: expected ${context.packageName}, got ${archiveInfo.packageName}.",
      )
    }
    val archiveVersionCode = extractVersionCode(archiveInfo)
    if (expectedVersionCode > 0 && archiveVersionCode < expectedVersionCode) {
      throw IllegalStateException(
        "APK versionCode $archiveVersionCode is older than expected $expectedVersionCode.",
      )
    }

    val installedCerts = signingCertDigests(installedInfo)
    val archiveCerts = signingCertDigests(archiveInfo)
    if (installedCerts.isEmpty() || archiveCerts.isEmpty() || installedCerts.intersect(archiveCerts).isEmpty()) {
      throw IllegalStateException("Downloaded APK signing certificate does not match the installed app.")
    }

    return VerifiedApk(
      sha256 = actualSha256,
      versionCode = archiveVersionCode,
      versionName = archiveInfo.versionName ?: "",
      sizeBytes = apkFile.length(),
    )
  }

  private fun clearCachedUpdateFiles(updatesDir: File) {
    val apk = File(updatesDir, DOWNLOAD_FILE_NAME)
    val meta = File(updatesDir, METADATA_FILE_NAME)
    if (apk.exists()) apk.delete()
    if (meta.exists()) meta.delete()
  }

  private fun writeCachedUpdateMeta(updatesDir: File, meta: CachedUpdateMeta) {
    val tmp = File(updatesDir, METADATA_TEMP_FILE_NAME)
    val target = File(updatesDir, METADATA_FILE_NAME)
    tmp.writeText(meta.toJson().toString(), Charsets.UTF_8)
    if (!tmp.renameTo(target)) {
      tmp.copyTo(target, overwrite = true)
      tmp.delete()
    }
  }

  /**
   * Returns verified persistent cached update metadata if `update.apk` is intact,
   * matches the installed app signature, and is strictly newer than the installed build.
   * Deletes the cached files only when the installed app has caught up or the files are corrupt.
   */
  private fun readVerifiedCachedUpdate(context: Context): CachedUpdateMeta? {
    val updatesDir = persistentUpdatesDir(context)
    val finalFile = File(updatesDir, DOWNLOAD_FILE_NAME)
    val metaFile = File(updatesDir, METADATA_FILE_NAME)
    if (!finalFile.isFile || !metaFile.isFile) {
      if (finalFile.exists() || metaFile.exists()) {
        clearCachedUpdateFiles(updatesDir)
      }
      return null
    }

    val parsed = try {
      JSONObject(metaFile.readText(Charsets.UTF_8))
    } catch (_: Exception) {
      clearCachedUpdateFiles(updatesDir)
      return null
    }

    val sha256 = parsed.optString("sha256", "").trim().lowercase(Locale.ROOT)
    val versionCode = parsed.optLong("versionCode", 0L)
    val versionName = parsed.optString("versionName", "")
    val sizeBytes = parsed.optLong("sizeBytes", 0L)
    val originHost = parsed.optString("originHost", "")
    val transport = parsed.optString("transport", "https")
    val downloadedAtMs = parsed.optLong("downloadedAtMs", 0L)
    val goodputMbps = parsed.optDouble("goodputMbps", 0.0).let { if (it.isNaN()) 0.0 else it }

    if (!SHA256_HEX_REGEX.matches(sha256) || versionCode <= 0L) {
      clearCachedUpdateFiles(updatesDir)
      return null
    }

    val installedInfo = installedPackageInfo(context)
    if (installedInfo != null && versionCode <= extractVersionCode(installedInfo)) {
      clearCachedUpdateFiles(updatesDir)
      return null
    }

    if (sizeBytes > 0L && finalFile.length() != sizeBytes) {
      clearCachedUpdateFiles(updatesDir)
      return null
    }

    return try {
      val verified = verifyApkFile(
        context = context,
        apkFile = finalFile,
        expectedSha256 = sha256,
        expectedVersionCode = versionCode,
      )
      CachedUpdateMeta(
        versionCode = verified.versionCode,
        versionName = versionName.ifBlank { verified.versionName },
        sha256 = verified.sha256,
        sizeBytes = verified.sizeBytes,
        originHost = originHost,
        transport = transport,
        downloadedAtMs = downloadedAtMs,
        goodputMbps = goodputMbps,
      )
    } catch (error: Throwable) {
      Log.w("T3AndroidSelfUpdate", "Discarding invalid cached update APK: ${error.message}")
      clearCachedUpdateFiles(updatesDir)
      null
    }
  }

  private fun verifyDownloadUrl(
    originHost: String,
    downloadUrl: String,
    viaQuic: Boolean,
    allowedHosts: List<String>,
  ): URI {
    val normalizedOrigin = originHost.trim().lowercase(Locale.ROOT).trimEnd('.')
    if (normalizedOrigin.isEmpty() || !allowedHosts.contains(normalizedOrigin)) {
      throw IllegalArgumentException("Host '$originHost' is not in the compile-time self-update allowlist.")
    }
    val uri = URI(downloadUrl)
    val path = uri.path ?: ""
    if (!ALLOWED_APK_PATHS.contains(path)) {
      throw IllegalArgumentException("Unexpected APK download path: $path")
    }
    if (viaQuic) {
      if (uri.scheme != "http" || uri.host != "127.0.0.1" || uri.port <= 0) {
        throw IllegalArgumentException("QUIC update download must use the local 127.0.0.1 tunnel endpoint.")
      }
      val tunnelRemoteHost = T3QuicTunnelModule.remoteHostForLocalPort(uri.port)
      if (tunnelRemoteHost == null || !tunnelRemoteHost.equals(normalizedOrigin, ignoreCase = true)) {
        throw IllegalArgumentException(
          "Local tunnel port ${uri.port} is not bound to whitelisted host '$normalizedOrigin'.",
        )
      }
    } else {
      val uriHost = (uri.host ?: "").trim().lowercase(Locale.ROOT).trimEnd('.')
      if (uri.scheme != "https" || uriHost != normalizedOrigin) {
        throw IllegalArgumentException("Direct APK download must use HTTPS on whitelisted host '$normalizedOrigin'.")
      }
    }
    return uri
  }

  private fun downloadApkInternal(context: Context, requestJson: String): DownloadOutcome {
    synchronized(downloadLock) {
      val allowedHosts = readAllowedHosts(context)
      if (allowedHosts.isEmpty()) {
        throw IllegalStateException("Self-update is disabled in this build.")
      }
      val req = JSONObject(requestJson)
      val originHost = req.optString("originHost", "")
      val downloadUrl = req.optString("downloadUrl", "")
      val expectedSha256 = req.optString("expectedSha256", "").trim().lowercase(Locale.ROOT)
      val expectedVersionCode = req.optLong("expectedVersionCode", 0L)
      val expectedVersionName = req.optString("expectedVersionName", "")
      val expectedSizeBytes = req.optLong("expectedSizeBytes", 0L)
      val viaQuic = req.optBoolean("viaQuic", false)
      val authHeader = req.optString("authHeader", "").trim()

      if (!SHA256_HEX_REGEX.matches(expectedSha256)) {
        throw IllegalArgumentException("Invalid expected SHA-256 digest.")
      }
      val verifiedUri = verifyDownloadUrl(originHost, downloadUrl, viaQuic, allowedHosts)
      val normalizedOrigin = originHost.trim().lowercase(Locale.ROOT).trimEnd('.')

      // Reuse persistent cached download if it already matches this version (or is even newer).
      val existing = readVerifiedCachedUpdate(context)
      if (existing != null) {
        if (existing.sha256 == expectedSha256 || (expectedVersionCode > 0L && existing.versionCode > expectedVersionCode)) {
          return DownloadOutcome(status = "already_cached", meta = existing)
        }
      }

      var transport = if (viaQuic) "quic" else "https"
      var goodputMbps = 0.0

      val updatesDir = persistentUpdatesDir(context)
      val partFile = File(updatesDir, PARTIAL_FILE_NAME)
      val finalFile = File(updatesDir, DOWNLOAD_FILE_NAME)
      if (partFile.exists()) partFile.delete()

      var actualSha256: String? = null
      var downloadedBytes = 0L

      // When downloading over QUIC, prefer direct-to-disk `quinn_bulk::FileBulkReceiver`
      // (zero loopback HTTP copy, BLAKE3-verified, native Rust direct file write at priority 2).
      if (viaQuic && T3QuicTunnelModule.isNativeLoaded()) {
        val pathWithQuery = buildString {
          append(verifiedUri.rawPath ?: "/api/mobile/android/apk")
          if (!verifiedUri.rawQuery.isNullOrEmpty()) {
            append('?').append(verifiedUri.rawQuery)
          }
        }
        val directHeaders = mutableMapOf(
          "Accept" to "application/vnd.android.package-archive",
          "X-T3-Transport-Class" to "bulk-file",
          "X-T3-Bulk-Priority" to "2",
          "X-T3-Bulk-Compression" to "raw",
        )
        if (authHeader.isNotEmpty()) {
          directHeaders["Authorization"] = authHeader
        }
        val progressDone = AtomicBoolean(false)
        sendEvent(
          "onSelfUpdateProgress",
          mapOf(
            "bytesDownloaded" to 0L,
            "totalBytes" to expectedSizeBytes,
            "transport" to "quic-bulk",
          ),
        )
        val progressPoller = Thread({
          var lastBytes = -1L
          var lastTotal = -1L
          while (!progressDone.get()) {
            try {
              Thread.sleep(150L)
            } catch (_: InterruptedException) {
              break
            }
            if (progressDone.get()) break
            val snap = T3QuicTunnelModule.getDownloadProgress(partFile.absolutePath) ?: continue
            val bytes = snap.optLong("bytesDownloaded", 0L)
            val rawTotal = snap.optLong("totalBytes", 0L)
            val total = if (rawTotal > 0L) rawTotal else expectedSizeBytes
            if (bytes != lastBytes || total != lastTotal) {
              lastBytes = bytes
              lastTotal = total
              sendEvent(
                "onSelfUpdateProgress",
                mapOf(
                  "bytesDownloaded" to bytes,
                  "totalBytes" to total,
                  "transport" to "quic-bulk",
                ),
              )
            }
          }
        }, "t3-bulk-progress").apply {
          isDaemon = true
          start()
        }
        val directResult = try {
          T3QuicTunnelModule.downloadFileDirectToPath(
            remoteHost = normalizedOrigin,
            path = pathWithQuery,
            destPath = partFile.absolutePath,
            headers = directHeaders,
            priority = 2,
          )
        } finally {
          progressDone.set(true)
          progressPoller.interrupt()
          try {
            progressPoller.join(300L)
          } catch (_: InterruptedException) {
            // Ignore interruption while stopping progress poller.
          }
        }
        val directError = directResult?.optString("error", "")?.takeIf { it.isNotEmpty() }
        if (
          directResult != null &&
          directError == null &&
          directResult.optInt("status", 0) == HttpURLConnection.HTTP_OK &&
          partFile.exists()
        ) {
          downloadedBytes = directResult.optLong("bytesWritten", partFile.length())
          goodputMbps = directResult.optDouble("goodputMbps", 0.0)
          transport = "quic-bulk"
          actualSha256 = computeFileSha256(partFile)
          sendEvent(
            "onSelfUpdateProgress",
            mapOf(
              "bytesDownloaded" to downloadedBytes,
              "totalBytes" to downloadedBytes,
              "transport" to transport,
              "goodputMbps" to goodputMbps,
            ),
          )
        } else {
          val reason = directError
            ?: if (directResult == null) "null native result" else "HTTP ${directResult.optInt("status", 0)}"
          Log.w(
            "T3AndroidSelfUpdate",
            "quinn-bulk direct APK download failed ($reason); falling back to HTTP over $transport",
          )
          if (partFile.exists()) {
            partFile.delete()
          }
        }
      }

      if (actualSha256 == null) {
        val connection = (URL(verifiedUri.toString()).openConnection() as HttpURLConnection).apply {
          requestMethod = "GET"
          instanceFollowRedirects = false
          connectTimeout = CONNECT_TIMEOUT_MS
          readTimeout = READ_TIMEOUT_MS
          setRequestProperty("Accept", "application/vnd.android.package-archive")
          setRequestProperty("X-T3-Transport-Class", "bulk-file")
          setRequestProperty("X-T3-Bulk-Priority", "2")
          setRequestProperty("X-T3-Bulk-Compression", "raw")
          if (authHeader.isNotEmpty()) {
            setRequestProperty("Authorization", authHeader)
          }
        }

        val totalBytes: Long
        try {
          val status = connection.responseCode
          if (status != HttpURLConnection.HTTP_OK) {
            throw IllegalStateException("APK download failed with HTTP $status.")
          }
          totalBytes = connection.contentLengthLong
          val digest = MessageDigest.getInstance("SHA-256")
          var lastEmitMs = 0L

          BufferedInputStream(connection.inputStream, 65_536).use { input ->
            FileOutputStream(partFile).use { output ->
              val buffer = ByteArray(65_536)
              while (true) {
                val read = input.read(buffer)
                if (read <= 0) break
                output.write(buffer, 0, read)
                digest.update(buffer, 0, read)
                downloadedBytes += read
                val now = System.currentTimeMillis()
                if (now - lastEmitMs >= 150L || (totalBytes > 0 && downloadedBytes >= totalBytes)) {
                  lastEmitMs = now
                  sendEvent(
                    "onSelfUpdateProgress",
                    mapOf(
                      "bytesDownloaded" to downloadedBytes,
                      "totalBytes" to totalBytes,
                      "transport" to transport,
                    ),
                  )
                }
              }
              output.fd.sync()
            }
          }
          actualSha256 = digest.digest().joinToString("") { "%02x".format(it) }
        } catch (error: Throwable) {
          partFile.delete()
          throw error
        } finally {
          connection.disconnect()
        }
      }

      // Only delete partFile on validation failure; keep any older verified cached APK untouched.
      val verified = try {
        verifyApkFile(
          context = context,
          apkFile = partFile,
          expectedSha256 = expectedSha256,
          expectedVersionCode = expectedVersionCode,
          precomputedSha256 = actualSha256,
        )
      } catch (error: Throwable) {
        partFile.delete()
        throw error
      }

      if (!partFile.renameTo(finalFile)) {
        partFile.copyTo(finalFile, overwrite = true)
        partFile.delete()
      }

      val meta = CachedUpdateMeta(
        versionCode = verified.versionCode,
        versionName = expectedVersionName.ifBlank { verified.versionName },
        sha256 = verified.sha256,
        sizeBytes = if (downloadedBytes > 0L) downloadedBytes else verified.sizeBytes,
        originHost = normalizedOrigin,
        transport = transport,
        downloadedAtMs = System.currentTimeMillis(),
        goodputMbps = goodputMbps,
      )
      writeCachedUpdateMeta(updatesDir, meta)
      return DownloadOutcome(status = "downloaded", meta = meta)
    }
  }

  private fun installCachedApkInternal(context: Context, expectedSha256: String?): String {
    val cached = synchronized(downloadLock) {
      readVerifiedCachedUpdate(context)
    } ?: throw IllegalStateException("No verified downloaded update APK is available.")

    val normalizedExpected = expectedSha256?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotEmpty() }
    if (normalizedExpected != null && cached.sha256 != normalizedExpected) {
      throw IllegalStateException("Cached APK SHA-256 does not match the requested update.")
    }

    val finalFile = File(persistentUpdatesDir(context), DOWNLOAD_FILE_NAME)
    if (!finalFile.isFile) {
      throw IllegalStateException("Cached update APK file is missing.")
    }

    if (!canRequestInstalls(context)) {
      return JSONObject()
        .put("status", "needs_permission")
        .put("transport", cached.transport)
        .put("bytesDownloaded", cached.sizeBytes)
        .put("sha256", cached.sha256)
        .put("versionCode", cached.versionCode)
        .put("versionName", cached.versionName)
        .apply { if (cached.goodputMbps > 0.0) put("goodputMbps", cached.goodputMbps) }
        .toString()
    }

    val apkUri = FileProvider.getUriForFile(
      context,
      "${context.packageName}.t3selfupdate.fileprovider",
      finalFile,
    )
    val installIntent = Intent(Intent.ACTION_VIEW).apply {
      setDataAndType(apkUri, "application/vnd.android.package-archive")
      addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
      addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
    }
    context.startActivity(installIntent)

    // Intentionally keep finalFile + metadata on disk so canceling/deferring the installer
    // does not force a re-download; it is replaced only by a newer download or after install.
    return JSONObject()
      .put("status", "installer_launched")
      .put("transport", cached.transport)
      .put("bytesDownloaded", cached.sizeBytes)
      .put("sha256", cached.sha256)
      .put("versionCode", cached.versionCode)
      .put("versionName", cached.versionName)
      .apply { if (cached.goodputMbps > 0.0) put("goodputMbps", cached.goodputMbps) }
      .toString()
  }

  override fun definition() = ModuleDefinition {
    Name("T3AndroidSelfUpdate")

    Events("onSelfUpdateProgress")

    Function("getSelfUpdateConfig") {
      val context = appContext.reactContext
      if (context == null) {
        return@Function JSONObject().put("enabled", false).toString()
      }
      val allowedHosts = readAllowedHosts(context)
      val info = installedPackageInfo(context)
      val hostsJson = JSONArray()
      for (host in allowedHosts) hostsJson.put(host)
      JSONObject()
        .put("enabled", allowedHosts.isNotEmpty())
        .put("allowedHosts", hostsJson)
        .put("packageName", context.packageName)
        .put("installedVersionCode", if (info != null) extractVersionCode(info) else 0L)
        .put("installedVersionName", info?.versionName ?: "")
        .put("canRequestPackageInstalls", canRequestInstalls(context))
        .toString()
    }

    Function("getQuicLocalBaseUrl") { host: String ->
      T3QuicTunnelModule.localBaseUrlForRemoteHost(host)
    }

    Function("openInstallPermissionSettings") {
      val context = appContext.reactContext ?: return@Function false
      openInstallPermissionSettingsInternal(context)
    }

    AsyncFunction("getCachedUpdate") {
      val context = appContext.reactContext ?: return@AsyncFunction null
      val cached = synchronized(downloadLock) { readVerifiedCachedUpdate(context) }
      cached?.toJson()?.toString()
    }

    AsyncFunction("downloadApk") { requestJson: String ->
      val context = appContext.reactContext
        ?: throw IllegalStateException("React context unavailable.")
      val outcome = downloadApkInternal(context, requestJson)
      outcome.meta
        .toJson()
        .put("status", outcome.status)
        .put("bytesDownloaded", outcome.meta.sizeBytes)
        .toString()
    }

    AsyncFunction("installCachedApk") { expectedSha256: String? ->
      val context = appContext.reactContext
        ?: throw IllegalStateException("React context unavailable.")
      installCachedApkInternal(context, expectedSha256)
    }

    AsyncFunction("downloadAndInstallApk") { requestJson: String ->
      val context = appContext.reactContext
        ?: throw IllegalStateException("React context unavailable.")
      val outcome = downloadApkInternal(context, requestJson)
      installCachedApkInternal(context, outcome.meta.sha256)
    }
  }
}
