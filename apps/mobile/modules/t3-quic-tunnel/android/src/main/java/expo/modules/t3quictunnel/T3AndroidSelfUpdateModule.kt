package expo.modules.t3quictunnel

import android.content.Context
import android.content.Intent
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.Build
import android.os.SystemClock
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
import java.util.LinkedHashMap
import java.util.Locale
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.max
import kotlin.math.round

class T3AndroidSelfUpdateModule : Module() {
  companion object {
    private const val ALLOWED_HOSTS_RESOURCE = "t3_self_update_allowed_hosts"
    private const val UPDATES_SUBDIR = "t3-updates"
    private const val PENDING_PROFILES_SUBDIR = "t3-update-profiles"
    private const val DOWNLOAD_FILE_NAME = "update.apk"
    private const val PARTIAL_FILE_NAME = "update.apk.part"
    private const val METADATA_FILE_NAME = "cached-update.json"
    private const val METADATA_TEMP_FILE_NAME = "cached-update.json.tmp"
    private const val CONNECT_TIMEOUT_MS = 15_000
    private const val READ_TIMEOUT_MS = 120_000
    private const val PROFILE_SCHEMA_VERSION = 1
    private const val PROFILE_SAMPLE_INTERVAL_MS = 250L
    private const val PROFILE_STALL_THRESHOLD_MS = 250L
    private const val PROFILE_MAX_SAMPLES = 1_200
    private const val PROFILE_MAX_STALLS = 200
    private const val PROFILE_MAX_EVENTS = 200
    private const val MAX_PENDING_PROFILES = 5
    private const val MAX_IN_MEMORY_PROFILES = 8
    private const val MAX_PENDING_PROFILE_BYTES = 1_500_000
    private const val HEADER_UPDATE_TRANSFER_ID = "X-T3-Update-Transfer-Id"
    private val ALLOWED_APK_PATHS = setOf("/api/mobile/android/apk", "/android.apk")
    private val SHA256_HEX_REGEX = Regex("^[0-9a-fA-F]{64}$")
    private val TRANSFER_ID_REGEX = Regex("^[a-zA-Z0-9_-]{8,96}$")
    private val downloadLock = Any()
    private val profileLock = Any()
    private val completedProfiles = LinkedHashMap<String, String>()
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
    val transferId: String? = null,
    val profile: JSONObject? = null,
  )

  private class HttpTransferProfiler(
    private val transferId: String,
    private val transport: String,
    private val path: String,
    private val expectedBytesInitial: Long,
    private val attemptIndex: Int,
  ) {
    private val startedAtMs = System.currentTimeMillis()
    private val startElapsedMs = SystemClock.elapsedRealtime()
    private val bytes = AtomicLong(0L)
    private val expectedBytes = AtomicLong(max(0L, expectedBytesInitial))
    private val phase = AtomicReference("handshake")
    private val httpReadWaitUs = AtomicLong(0L)
    private val diskWriteWaitUs = AtomicLong(0L)
    private val verifyHashWaitUs = AtomicLong(0L)
    private val progressCbWaitUs = AtomicLong(0L)
    private val stopped = AtomicBoolean(false)
    private val stateLock = Any()

    private val samples = mutableListOf<JSONObject>()
    private val stalls = mutableListOf<JSONObject>()
    private val explicitStalls = mutableListOf<JSONObject>()
    private val events = mutableListOf<JSONObject>()

    private var prevSampleMs = 0L
    private var prevBytes = 0L
    private var peakSampleMbps = 0.0
    private var sampleStride = 1
    private var openStallStartMs: Long? = null
    private var openStallBytesAtStart = 0L
    private var openStallWhere = "handshake"

    private var requestSentMs: Long? = null
    private var headersReceivedMs: Long? = null
    private var firstByteMs: Long? = null
    private var downloadDoneMs: Long? = null

    private val samplerThread: Thread

    init {
      takeSample(false)
      samplerThread = Thread({
        while (!stopped.get()) {
          try {
            Thread.sleep(PROFILE_SAMPLE_INTERVAL_MS)
          } catch (_: InterruptedException) {
            break
          }
          if (stopped.get()) break
          takeSample(false)
        }
      }, "t3-http-profiler").apply {
        isDaemon = true
        start()
      }
    }

    fun elapsedMs(): Long = max(0L, SystemClock.elapsedRealtime() - startElapsedMs)

    fun setPhase(nextPhase: String) {
      phase.set(nextPhase)
    }

    fun setExpectedBytes(total: Long) {
      if (total > 0L) expectedBytes.set(total)
    }

    fun markRequestSent() {
      if (requestSentMs == null) requestSentMs = elapsedMs()
    }

    fun markHeadersReceived() {
      if (headersReceivedMs == null) headersReceivedMs = elapsedMs()
    }

    fun markDownloadDone() {
      downloadDoneMs = elapsedMs()
    }

    fun addBytes(delta: Long) {
      if (delta <= 0L) return
      val prev = bytes.getAndAdd(delta)
      if (prev == 0L && firstByteMs == null) {
        firstByteMs = elapsedMs()
      }
    }

    fun addHttpReadWaitNanos(ns: Long) {
      if (ns > 0L) httpReadWaitUs.addAndGet(ns / 1_000L)
    }

    fun addDiskWriteWaitNanos(ns: Long) {
      if (ns > 0L) diskWriteWaitUs.addAndGet(ns / 1_000L)
    }

    fun addVerifyHashWaitNanos(ns: Long) {
      if (ns > 0L) verifyHashWaitUs.addAndGet(ns / 1_000L)
    }

    fun addProgressCallbackWaitNanos(ns: Long) {
      if (ns > 0L) progressCbWaitUs.addAndGet(ns / 1_000L)
    }

    fun recordEvent(kind: String, detail: String? = null) {
      val atMs = elapsedMs()
      synchronized(stateLock) {
        if (events.size < PROFILE_MAX_EVENTS) {
          events.add(
            JSONObject()
              .put("atMs", atMs)
              .put("kind", kind)
              .apply { if (detail != null) put("detail", detail) },
          )
        }
      }
    }

    fun recordBlockingStall(
      where: String,
      startMs: Long,
      endMs: Long,
      bytesBefore: Long,
      bytesAfter: Long,
      note: String,
    ) {
      val dur = max(0L, endMs - startMs)
      if (dur < PROFILE_STALL_THRESHOLD_MS) return
      synchronized(stateLock) {
        if (explicitStalls.size < PROFILE_MAX_STALLS) {
          explicitStalls.add(
            JSONObject()
              .put("startMs", startMs)
              .put("endMs", endMs)
              .put("durationMs", dur)
              .put("bytesAtStart", bytesBefore)
              .put("bytesAtEnd", bytesAfter)
              .put("where", where)
              .put("note", note),
          )
        }
      }
    }

    private fun buildWaitsJson(): JSONObject {
      val waits = JSONObject()
      val httpMs = httpReadWaitUs.get() / 1_000L
      val diskMs = diskWriteWaitUs.get() / 1_000L
      val hashMs = verifyHashWaitUs.get() / 1_000L
      val cbMs = progressCbWaitUs.get() / 1_000L
      if (httpMs > 0L) waits.put("httpReadWaitMs", httpMs)
      if (diskMs > 0L) waits.put("diskWriteMs", diskMs)
      if (hashMs > 0L) waits.put("verifyHashMs", hashMs)
      if (cbMs > 0L) waits.put("progressCallbackMs", cbMs)
      return waits
    }

    private fun compactSamplesLocked() {
      if (samples.size <= 2) return
      val last = samples.removeAt(samples.lastIndex)
      val next = mutableListOf<JSONObject>()
      var idx = 0
      while (idx < samples.size) {
        next.add(samples[idx])
        idx += 2
      }
      next.add(last)
      samples.clear()
      samples.addAll(next)
      sampleStride *= 2
    }

    private fun takeSample(isFinal: Boolean) {
      val nowMs = elapsedMs()
      val curBytes = bytes.get()
      val curPhase = phase.get()
      val waits = buildWaitsJson()

      synchronized(stateLock) {
        val dtMs = max(0L, nowMs - prevSampleMs)
        val deltaBytes = max(0L, curBytes - prevBytes)
        val rateMbps = if (dtMs > 0L) {
          round(((deltaBytes.toDouble() * 8.0) / (dtMs.toDouble() * 1_000.0)) * 100.0) / 100.0
        } else {
          0.0
        }
        if (rateMbps > peakSampleMbps) {
          peakSampleMbps = rateMbps
        }

        val currentOpenStart = openStallStartMs
        if (deltaBytes == 0L && dtMs > 0L && curPhase != "idle") {
          if (currentOpenStart == null) {
            openStallStartMs = prevSampleMs
            openStallBytesAtStart = prevBytes
            openStallWhere = curPhase
          }
        } else if (currentOpenStart != null) {
          val dur = max(0L, nowMs - currentOpenStart)
          if (dur >= PROFILE_STALL_THRESHOLD_MS && stalls.size < PROFILE_MAX_STALLS) {
            stalls.add(
              JSONObject()
                .put("startMs", currentOpenStart)
                .put("endMs", nowMs)
                .put("durationMs", dur)
                .put("bytesAtStart", openStallBytesAtStart)
                .put("bytesAtEnd", curBytes)
                .put("where", openStallWhere)
                .put("note", "no HTTP payload progress during $openStallWhere"),
            )
          }
          openStallStartMs = null
        }

        val finalOpenStart = openStallStartMs
        if (isFinal && finalOpenStart != null) {
          val dur = max(0L, nowMs - finalOpenStart)
          if (dur >= PROFILE_STALL_THRESHOLD_MS && stalls.size < PROFILE_MAX_STALLS) {
            stalls.add(
              JSONObject()
                .put("startMs", finalOpenStart)
                .put("endMs", nowMs)
                .put("durationMs", dur)
                .put("bytesAtStart", openStallBytesAtStart)
                .put("bytesAtEnd", curBytes)
                .put("where", openStallWhere)
                .put("note", "HTTP transfer ended during stall in $openStallWhere"),
            )
          }
          openStallStartMs = null
        }

        if (samples.size >= PROFILE_MAX_SAMPLES) {
          compactSamplesLocked()
        }
        samples.add(
          JSONObject()
            .put("tMs", nowMs)
            .put("bytes", curBytes)
            .put("deltaBytes", deltaBytes)
            .put("rateMbps", rateMbps)
            .put("phase", curPhase)
            .put("waitsMs", waits),
        )
        prevSampleMs = nowMs
        prevBytes = curBytes
      }
    }

    fun finish(status: String, error: String?): JSONObject {
      stopped.set(true)
      samplerThread.interrupt()
      try {
        samplerThread.join(200L)
      } catch (_: InterruptedException) {
        // Ignore while stopping background profiler thread.
      }
      takeSample(true)

      val durationMs = elapsedMs()
      val finishedAtMs = System.currentTimeMillis()
      val transferred = bytes.get()
      val expected = expectedBytes.get()
      val avgMbps = if (durationMs > 0L) {
        round(((transferred.toDouble() * 8.0) / (durationMs.toDouble() * 1_000.0)) * 100.0) / 100.0
      } else {
        0.0
      }

      val allStalls = mutableListOf<JSONObject>()
      val samplesArr = JSONArray()
      val eventsArr = JSONArray()
      val strideSnapshot: Int
      val peakSnapshot: Double

      synchronized(stateLock) {
        allStalls.addAll(stalls)
        for (exp in explicitStalls) {
          val expStart = exp.optLong("startMs", 0L)
          val expEnd = exp.optLong("endMs", 0L)
          val overlaps = allStalls.any { existing ->
            val s = existing.optLong("startMs", 0L)
            val e = existing.optLong("endMs", 0L)
            s <= expEnd && expStart <= e
          }
          if (!overlaps && allStalls.size < PROFILE_MAX_STALLS) {
            allStalls.add(exp)
          }
        }
        allStalls.sortBy { it.optLong("startMs", 0L) }
        for (sample in samples) samplesArr.put(sample)
        for (ev in events) eventsArr.put(ev)
        strideSnapshot = sampleStride
        peakSnapshot = peakSampleMbps
      }

      var stallCount250 = 0L
      var stallCount1000 = 0L
      var maxStall = 0L
      var totalStalled = 0L
      val stallsArr = JSONArray()
      for (stall in allStalls) {
        val d = stall.optLong("durationMs", 0L)
        if (d >= 250L) stallCount250 += 1L
        if (d >= 1000L) stallCount1000 += 1L
        if (d > maxStall) maxStall = d
        totalStalled += d
        stallsArr.put(stall)
      }

      val milestones = JSONObject().apply {
        requestSentMs?.let { put("requestSentMs", it) }
        headersReceivedMs?.let { put("headersReceivedMs", it) }
        firstByteMs?.let { put("firstByteMs", it) }
        downloadDoneMs?.let { put("downloadDoneMs", it) }
      }

      return JSONObject()
        .put("schemaVersion", PROFILE_SCHEMA_VERSION)
        .put("transferId", transferId)
        .put("role", "client")
        .put("attemptIndex", attemptIndex)
        .put("startedAtMs", startedAtMs)
        .put("finishedAtMs", finishedAtMs)
        .put("durationMs", durationMs)
        .put("status", status)
        .put("error", error ?: JSONObject.NULL)
        .put("transport", transport)
        .put("path", path)
        .apply { if (expected > 0L) put("expectedBytes", expected) }
        .put("transferredBytes", transferred)
        .put("avgGoodputMbps", avgMbps)
        .put("peakSampleMbps", peakSnapshot)
        .apply { firstByteMs?.let { put("timeToFirstByteMs", it) } }
        .put("stallCount250ms", stallCount250)
        .put("stallCount1000ms", stallCount1000)
        .put("maxStallMs", maxStall)
        .put("totalStalledMs", totalStalled)
        .put("sampleIntervalMs", PROFILE_SAMPLE_INTERVAL_MS)
        .put("sampleStride", strideSnapshot)
        .put("milestones", milestones)
        .put("waitsMs", buildWaitsJson())
        .put("samples", samplesArr)
        .put("stalls", stallsArr)
        .put("events", eventsArr)
    }
  }

  private fun storeCompletedProfile(transferId: String, profile: JSONObject) {
    val serialized = profile.toString()
    synchronized(profileLock) {
      completedProfiles.remove(transferId)
      while (completedProfiles.size >= MAX_IN_MEMORY_PROFILES) {
        val oldestKey = completedProfiles.keys.firstOrNull() ?: break
        completedProfiles.remove(oldestKey)
      }
      completedProfiles[transferId] = serialized
    }
  }

  private fun takeCompletedProfile(transferId: String): String? {
    synchronized(profileLock) {
      return completedProfiles.remove(transferId)
    }
  }

  private fun pendingProfilesDir(context: Context): File =
    File(context.cacheDir, PENDING_PROFILES_SUBDIR).apply { mkdirs() }

  private fun savePendingProfileInternal(
    context: Context,
    transferId: String,
    payloadJson: String,
  ): Boolean {
    if (!TRANSFER_ID_REGEX.matches(transferId)) return false
    if (payloadJson.length > MAX_PENDING_PROFILE_BYTES) return false
    return try {
      val dir = pendingProfilesDir(context)
      val tmp = File(dir, ".$transferId.tmp")
      val target = File(dir, "$transferId.json")
      tmp.writeText(payloadJson, Charsets.UTF_8)
      if (!tmp.renameTo(target)) {
        tmp.copyTo(target, overwrite = true)
        tmp.delete()
      }
      val existing = dir
        .listFiles { file -> file.isFile && file.name.endsWith(".json") && !file.name.startsWith(".") }
        ?.sortedByDescending { it.lastModified() }
        ?: emptyList()
      if (existing.size > MAX_PENDING_PROFILES) {
        for (stale in existing.drop(MAX_PENDING_PROFILES)) {
          stale.delete()
        }
      }
      true
    } catch (_: Exception) {
      false
    }
  }

  private fun listPendingProfilesInternal(context: Context): String {
    return try {
      val dir = pendingProfilesDir(context)
      val files = dir
        .listFiles { file -> file.isFile && file.name.endsWith(".json") && !file.name.startsWith(".") }
        ?.sortedBy { it.lastModified() }
        ?: emptyList()
      val arr = JSONArray()
      for (file in files.take(MAX_PENDING_PROFILES)) {
        val transferId = file.name.removeSuffix(".json")
        if (!TRANSFER_ID_REGEX.matches(transferId)) continue
        try {
          val text = file.readText(Charsets.UTF_8)
          arr.put(
            JSONObject()
              .put("transferId", transferId)
              .put("payloadJson", text),
          )
        } catch (_: Exception) {
          file.delete()
        }
      }
      arr.toString()
    } catch (_: Exception) {
      "[]"
    }
  }

  private fun deletePendingProfileInternal(context: Context, transferId: String): Boolean {
    if (!TRANSFER_ID_REGEX.matches(transferId)) return false
    return try {
      val target = File(pendingProfilesDir(context), "$transferId.json")
      !target.exists() || target.delete()
    } catch (_: Exception) {
      false
    }
  }

  private fun resolveActiveNetworkType(context: Context): String {
    return try {
      val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        ?: return "unknown"
      val network = cm.activeNetwork ?: return "none"
      val caps = cm.getNetworkCapabilities(network) ?: return "unknown"
      val isVpn = caps.hasTransport(NetworkCapabilities.TRANSPORT_VPN)
      val base = when {
        caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> "wifi"
        caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> "cellular"
        caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> "ethernet"
        isVpn -> "vpn"
        else -> "other"
      }
      if (isVpn && base != "vpn") "$base+vpn" else base
    } catch (_: SecurityException) {
      "unknown"
    } catch (_: Exception) {
      "unknown"
    }
  }

  private fun buildDeviceContext(
    context: Context,
    originHost: String,
    toVersionCode: Long,
    toVersionName: String,
    targetSha256: String,
  ): JSONObject {
    val installed = installedPackageInfo(context)
    val model = listOf(Build.MANUFACTURER ?: "", Build.MODEL ?: "")
      .map { it.trim() }
      .filter { it.isNotEmpty() }
      .distinct()
      .joinToString(" ")
    return JSONObject()
      .put("fromVersionCode", if (installed != null) extractVersionCode(installed) else JSONObject.NULL)
      .put("fromVersionName", installed?.versionName ?: JSONObject.NULL)
      .put("toVersionCode", if (toVersionCode > 0L) toVersionCode else JSONObject.NULL)
      .put("toVersionName", toVersionName.ifBlank { null } ?: JSONObject.NULL)
      .put("targetSha256", targetSha256.ifBlank { null } ?: JSONObject.NULL)
      .put("androidSdk", Build.VERSION.SDK_INT)
      .put("deviceModel", model.ifBlank { null } ?: JSONObject.NULL)
      .put("activeNetworkType", resolveActiveNetworkType(context))
      .put("originHost", originHost)
  }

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
      val requestedTransferId = req.optString("transferId", "").trim()
      val transferId = if (TRANSFER_ID_REGEX.matches(requestedTransferId)) {
        requestedTransferId
      } else {
        "android-${UUID.randomUUID()}"
      }
      val ensureTunnelStartMs = if (req.has("ensureTunnelStartMs") && !req.isNull("ensureTunnelStartMs")) {
        req.optDouble("ensureTunnelStartMs").takeIf { it.isFinite() }
      } else {
        null
      }
      val ensureTunnelDoneMs = if (req.has("ensureTunnelDoneMs") && !req.isNull("ensureTunnelDoneMs")) {
        req.optDouble("ensureTunnelDoneMs").takeIf { it.isFinite() }
      } else {
        null
      }

      if (!SHA256_HEX_REGEX.matches(expectedSha256)) {
        throw IllegalArgumentException("Invalid expected SHA-256 digest.")
      }
      val verifiedUri = verifyDownloadUrl(originHost, downloadUrl, viaQuic, allowedHosts)
      val normalizedOrigin = originHost.trim().lowercase(Locale.ROOT).trimEnd('.')
      val requestPath = verifiedUri.rawPath ?: "/api/mobile/android/apk"

      // Reuse persistent cached download if it already matches this version (or is even newer).
      val existing = readVerifiedCachedUpdate(context)
      if (existing != null) {
        if (existing.sha256 == expectedSha256 || (expectedVersionCode > 0L && existing.versionCode > expectedVersionCode)) {
          return DownloadOutcome(status = "already_cached", meta = existing)
        }
      }

      val overallStartedAtMs = System.currentTimeMillis()
      val overallStartElapsedMs = SystemClock.elapsedRealtime()
      val elapsedOverallMs = { max(0L, SystemClock.elapsedRealtime() - overallStartElapsedMs) }
      val deviceContext = buildDeviceContext(
        context = context,
        originHost = normalizedOrigin,
        toVersionCode = expectedVersionCode,
        toVersionName = expectedVersionName,
        targetSha256 = expectedSha256,
      )

      var transport = if (viaQuic) "quic" else "https"
      var goodputMbps = 0.0
      val priorAttempts = mutableListOf<JSONObject>()
      var primaryProfile: JSONObject? = null
      var rustHttpProxyProfile: JSONObject? = null
      var fallbackTriggeredMs: Long? = null
      var fallbackReason: String? = null
      var sha256StartMs: Long? = null
      var sha256DoneMs: Long? = null
      var sha256DurationMs = 0L
      var verifyApkStartMs: Long? = null
      var verifyApkDoneMs: Long? = null
      var cacheCommitMs: Long? = null

      val updatesDir = persistentUpdatesDir(context)
      val partFile = File(updatesDir, PARTIAL_FILE_NAME)
      val finalFile = File(updatesDir, DOWNLOAD_FILE_NAME)
      if (partFile.exists()) partFile.delete()

      var actualSha256: String? = null
      var downloadedBytes = 0L

      fun finalizeAndStoreProfile(finalStatus: String, finalError: String?): JSONObject {
        val overallDurationMs = elapsedOverallMs()
        val overallFinishedAtMs = System.currentTimeMillis()
        val base = primaryProfile ?: JSONObject()
          .put("schemaVersion", PROFILE_SCHEMA_VERSION)
          .put("transferId", transferId)
          .put("role", "client")
          .put("startedAtMs", overallStartedAtMs)
          .put("finishedAtMs", overallFinishedAtMs)
          .put("durationMs", overallDurationMs)
          .put("status", finalStatus)
          .put("error", finalError ?: JSONObject.NULL)
          .put("transport", transport)
          .put("path", requestPath)
          .apply { if (expectedSizeBytes > 0L) put("expectedBytes", expectedSizeBytes) }
          .put("transferredBytes", downloadedBytes)
          .put(
            "avgGoodputMbps",
            if (overallDurationMs > 0L) {
              round(((downloadedBytes.toDouble() * 8.0) / (overallDurationMs.toDouble() * 1_000.0)) * 100.0) / 100.0
            } else {
              0.0
            },
          )
          .put("peakSampleMbps", 0.0)
          .put("stallCount250ms", 0)
          .put("stallCount1000ms", 0)
          .put("maxStallMs", 0)
          .put("totalStalledMs", 0)
          .put("sampleIntervalMs", PROFILE_SAMPLE_INTERVAL_MS)
          .put("sampleStride", 1)
          .put("milestones", JSONObject())
          .put("waitsMs", JSONObject())
          .put("samples", JSONArray())
          .put("stalls", JSONArray())
          .put("events", JSONArray())

        base.put("schemaVersion", PROFILE_SCHEMA_VERSION)
        base.put("transferId", transferId)
        base.put("role", "client")
        base.put("startedAtMs", overallStartedAtMs)
        base.put("finishedAtMs", overallFinishedAtMs)
        base.put("durationMs", overallDurationMs)
        base.put("status", finalStatus)
        base.put("error", finalError ?: JSONObject.NULL)
        base.put("transport", transport)
        base.put("device", deviceContext)

        val milestones = base.optJSONObject("milestones") ?: JSONObject().also { base.put("milestones", it) }
        ensureTunnelStartMs?.let { milestones.put("ensureTunnelStartMs", it) }
        ensureTunnelDoneMs?.let { milestones.put("ensureTunnelDoneMs", it) }
        sha256StartMs?.let { milestones.put("sha256StartMs", it) }
        sha256DoneMs?.let { milestones.put("sha256DoneMs", it) }
        verifyApkStartMs?.let { milestones.put("verifyApkStartMs", it) }
        verifyApkDoneMs?.let { milestones.put("verifyApkDoneMs", it) }
        cacheCommitMs?.let { milestones.put("cacheCommitMs", it) }
        fallbackTriggeredMs?.let { milestones.put("fallbackTriggeredMs", it) }
        fallbackReason?.let { milestones.put("fallbackReason", it) }
        if (priorAttempts.isNotEmpty()) {
          milestones.put("retryAttempts", priorAttempts.size)
        }

        if (sha256DurationMs > 0L) {
          val waits = base.optJSONObject("waitsMs") ?: JSONObject().also { base.put("waitsMs", it) }
          val prevVerify = waits.optLong("verifyHashMs", 0L)
          waits.put("verifyHashMs", prevVerify + sha256DurationMs)
        }

        val httpRust = rustHttpProxyProfile
        if (httpRust != null) {
          if (!base.has("finalQuinn") && httpRust.has("finalQuinn")) {
            base.put("finalQuinn", httpRust.opt("finalQuinn"))
          }
          if (!base.has("finalBulk") && httpRust.has("finalBulk")) {
            base.put("finalBulk", httpRust.opt("finalBulk"))
          }
          if (!base.has("wireBytes") && httpRust.has("wireBytes")) {
            base.put("wireBytes", httpRust.opt("wireBytes"))
          }
          priorAttempts.add(httpRust)
        }

        if (fallbackTriggeredMs != null) {
          val events = base.optJSONArray("events") ?: JSONArray().also { base.put("events", it) }
          if (events.length() < PROFILE_MAX_EVENTS) {
            events.put(
              JSONObject()
                .put("atMs", fallbackTriggeredMs)
                .put("kind", if (transport == "https") "quic_fallback_to_https" else "bulk_fallback_to_primary")
                .put("detail", fallbackReason ?: "direct quinn-bulk download failed"),
            )
          }
        }

        if (priorAttempts.isNotEmpty()) {
          val attemptsArr = JSONArray()
          for (attempt in priorAttempts) {
            attempt.remove("attempts")
            attemptsArr.put(attempt)
          }
          base.put("attempts", attemptsArr)
        }

        storeCompletedProfile(transferId, base)
        return base
      }

      try {
        // When downloading over QUIC, prefer direct-to-disk `quinn_bulk::FileBulkReceiver`
        // (zero loopback HTTP copy, BLAKE3-verified, native Rust direct file write at priority 2).
        if (viaQuic && T3QuicTunnelModule.isNativeLoaded()) {
          val pathWithQuery = buildString {
            append(requestPath)
            if (!verifiedUri.rawQuery.isNullOrEmpty()) {
              append('?').append(verifiedUri.rawQuery)
            }
          }
          val directHeaders = mutableMapOf(
            "Accept" to "application/vnd.android.package-archive",
            "X-T3-Transport-Class" to "bulk-file",
            "X-T3-Bulk-Priority" to "2",
            "X-T3-Bulk-Compression" to "raw",
            HEADER_UPDATE_TRANSFER_ID to transferId,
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
          val takenRustProfile = T3QuicTunnelModule.takeTransferProfile(transferId)
          val rustBulkProfile = directResult?.optJSONObject("profile") ?: takenRustProfile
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
            primaryProfile = rustBulkProfile
            sha256StartMs = elapsedOverallMs()
            val hashStart = SystemClock.elapsedRealtime()
            actualSha256 = computeFileSha256(partFile)
            sha256DurationMs = max(0L, SystemClock.elapsedRealtime() - hashStart)
            sha256DoneMs = elapsedOverallMs()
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
            fallbackTriggeredMs = elapsedOverallMs()
            fallbackReason = reason
            if (rustBulkProfile != null) {
              rustBulkProfile.put("status", "fallback")
              rustBulkProfile.put("attemptIndex", 1)
              if (rustBulkProfile.isNull("error")) {
                rustBulkProfile.put("error", reason)
              }
              priorAttempts.add(rustBulkProfile)
            }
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
          val attemptIndex = if (priorAttempts.isEmpty()) 1 else priorAttempts.size + 1
          val httpProfiler = HttpTransferProfiler(
            transferId = transferId,
            transport = transport,
            path = requestPath,
            expectedBytesInitial = expectedSizeBytes,
            attemptIndex = attemptIndex,
          )
          val connection = (URL(verifiedUri.toString()).openConnection() as HttpURLConnection).apply {
            requestMethod = "GET"
            instanceFollowRedirects = false
            connectTimeout = CONNECT_TIMEOUT_MS
            readTimeout = READ_TIMEOUT_MS
            setRequestProperty("Accept", "application/vnd.android.package-archive")
            setRequestProperty("X-T3-Transport-Class", "bulk-file")
            setRequestProperty("X-T3-Bulk-Priority", "2")
            setRequestProperty("X-T3-Bulk-Compression", "raw")
            setRequestProperty(HEADER_UPDATE_TRANSFER_ID, transferId)
            if (authHeader.isNotEmpty()) {
              setRequestProperty("Authorization", authHeader)
            }
          }

          val readPhaseName = if (viaQuic) "quic_read" else "https_read"
          var httpStatus = "failed"
          var httpError: String? = null
          try {
            httpProfiler.setPhase("handshake")
            httpProfiler.markRequestSent()
            val status = connection.responseCode
            httpProfiler.markHeadersReceived()
            if (status != HttpURLConnection.HTTP_OK) {
              throw IllegalStateException("APK download failed with HTTP $status.")
            }
            val totalBytes = connection.contentLengthLong
            if (totalBytes > 0L) {
              httpProfiler.setExpectedBytes(totalBytes)
            }
            val digest = MessageDigest.getInstance("SHA-256")
            var lastEmitMs = 0L

            BufferedInputStream(connection.inputStream, 65_536).use { input ->
              FileOutputStream(partFile).use { output ->
                val buffer = ByteArray(65_536)
                while (true) {
                  httpProfiler.setPhase(readPhaseName)
                  val readStartNs = SystemClock.elapsedRealtimeNanos()
                  val readStartMs = httpProfiler.elapsedMs()
                  val bytesBeforeRead = downloadedBytes
                  val read = input.read(buffer)
                  val readDurNs = SystemClock.elapsedRealtimeNanos() - readStartNs
                  httpProfiler.addHttpReadWaitNanos(readDurNs)
                  if (readDurNs / 1_000_000L >= PROFILE_STALL_THRESHOLD_MS) {
                    httpProfiler.recordBlockingStall(
                      where = readPhaseName,
                      startMs = readStartMs,
                      endMs = httpProfiler.elapsedMs(),
                      bytesBefore = bytesBeforeRead,
                      bytesAfter = bytesBeforeRead + max(0, read).toLong(),
                      note = "blocking HttpURLConnection input.read stall",
                    )
                  }
                  if (read <= 0) break

                  httpProfiler.setPhase("disk_write")
                  val writeStartNs = SystemClock.elapsedRealtimeNanos()
                  val writeStartMs = httpProfiler.elapsedMs()
                  output.write(buffer, 0, read)
                  val writeDurNs = SystemClock.elapsedRealtimeNanos() - writeStartNs
                  httpProfiler.addDiskWriteWaitNanos(writeDurNs)
                  if (writeDurNs / 1_000_000L >= PROFILE_STALL_THRESHOLD_MS) {
                    httpProfiler.recordBlockingStall(
                      where = "disk_write",
                      startMs = writeStartMs,
                      endMs = httpProfiler.elapsedMs(),
                      bytesBefore = downloadedBytes,
                      bytesAfter = downloadedBytes + read,
                      note = "slow Android flash output.write",
                    )
                  }

                  val hashStartNs = SystemClock.elapsedRealtimeNanos()
                  digest.update(buffer, 0, read)
                  httpProfiler.addVerifyHashWaitNanos(SystemClock.elapsedRealtimeNanos() - hashStartNs)

                  downloadedBytes += read
                  httpProfiler.addBytes(read.toLong())

                  val now = System.currentTimeMillis()
                  if (now - lastEmitMs >= 150L || (totalBytes > 0 && downloadedBytes >= totalBytes)) {
                    lastEmitMs = now
                    val cbStartNs = SystemClock.elapsedRealtimeNanos()
                    sendEvent(
                      "onSelfUpdateProgress",
                      mapOf(
                        "bytesDownloaded" to downloadedBytes,
                        "totalBytes" to totalBytes,
                        "transport" to transport,
                      ),
                    )
                    httpProfiler.addProgressCallbackWaitNanos(SystemClock.elapsedRealtimeNanos() - cbStartNs)
                  }
                }
                httpProfiler.setPhase("disk_write")
                val syncStartNs = SystemClock.elapsedRealtimeNanos()
                output.fd.sync()
                httpProfiler.addDiskWriteWaitNanos(SystemClock.elapsedRealtimeNanos() - syncStartNs)
              }
            }
            httpProfiler.setPhase("verifying")
            val finalHashStartNs = SystemClock.elapsedRealtimeNanos()
            actualSha256 = digest.digest().joinToString("") { "%02x".format(it) }
            httpProfiler.addVerifyHashWaitNanos(SystemClock.elapsedRealtimeNanos() - finalHashStartNs)
            httpProfiler.markDownloadDone()
            httpStatus = "completed"
          } catch (error: Throwable) {
            httpError = error.message ?: error.toString()
            partFile.delete()
            throw error
          } finally {
            connection.disconnect()
            primaryProfile = httpProfiler.finish(httpStatus, httpError)
            if (viaQuic && T3QuicTunnelModule.isNativeLoaded()) {
              rustHttpProxyProfile = T3QuicTunnelModule.takeTransferProfile(transferId)
            }
          }
        }

        // Only delete partFile on validation failure; keep any older verified cached APK untouched.
        verifyApkStartMs = elapsedOverallMs()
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
        verifyApkDoneMs = elapsedOverallMs()

        if (!partFile.renameTo(finalFile)) {
          partFile.copyTo(finalFile, overwrite = true)
          partFile.delete()
        }

        val finalSizeBytes = if (downloadedBytes > 0L) downloadedBytes else verified.sizeBytes
        val overallDur = elapsedOverallMs()
        if (goodputMbps <= 0.0 && overallDur > 0L && finalSizeBytes > 0L) {
          goodputMbps = round(((finalSizeBytes.toDouble() * 8.0) / (overallDur.toDouble() * 1_000.0)) * 100.0) / 100.0
        }

        val meta = CachedUpdateMeta(
          versionCode = verified.versionCode,
          versionName = expectedVersionName.ifBlank { verified.versionName },
          sha256 = verified.sha256,
          sizeBytes = finalSizeBytes,
          originHost = normalizedOrigin,
          transport = transport,
          downloadedAtMs = System.currentTimeMillis(),
          goodputMbps = goodputMbps,
        )
        writeCachedUpdateMeta(updatesDir, meta)
        cacheCommitMs = elapsedOverallMs()
        val finalProfile = finalizeAndStoreProfile("completed", null)
        return DownloadOutcome(
          status = "downloaded",
          meta = meta,
          transferId = transferId,
          profile = finalProfile,
        )
      } catch (error: Throwable) {
        val errMessage = error.message ?: error.toString()
        finalizeAndStoreProfile("failed", errMessage)
        throw error
      }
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

    Function("takeTransferProfile") { transferId: String ->
      takeCompletedProfile(transferId)
    }

    Function("savePendingProfile") { transferId: String, payloadJson: String ->
      val context = appContext.reactContext ?: return@Function false
      savePendingProfileInternal(context, transferId, payloadJson)
    }

    Function("listPendingProfiles") {
      val context = appContext.reactContext ?: return@Function "[]"
      listPendingProfilesInternal(context)
    }

    Function("deletePendingProfile") { transferId: String ->
      val context = appContext.reactContext ?: return@Function false
      deletePendingProfileInternal(context, transferId)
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
        .apply {
          outcome.transferId?.let { put("transferId", it) }
          outcome.profile?.let { put("profile", it) }
        }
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
      val installResult = JSONObject(installCachedApkInternal(context, outcome.meta.sha256))
      outcome.transferId?.let { installResult.put("transferId", it) }
      outcome.profile?.let { installResult.put("profile", it) }
      installResult.toString()
    }
  }
}
