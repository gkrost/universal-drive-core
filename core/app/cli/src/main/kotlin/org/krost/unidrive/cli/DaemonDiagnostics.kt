package org.krost.unidrive.cli

import org.krost.unidrive.io.OwnerOnly
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import javax.management.ObjectName

internal interface DaemonDiagnostics {
    sealed interface Outcome {
        data class Report(
            val text: String,
        ) : Outcome

        data class Recording(
            val path: Path,
            val stopsAtMs: Long,
        ) : Outcome

        data class Unsupported(
            val reason: String,
        ) : Outcome

        data object Busy : Outcome
    }

    fun nativeMemory(): Outcome

    fun trimNativeHeap(): Outcome

    fun startRecording(durationMs: Long): Outcome

    fun close()
}

internal class JvmDaemonDiagnostics(
    private val diagDir: Path,
    private val nowMs: () -> Long = System::currentTimeMillis,
) : DaemonDiagnostics {
    private val dcmd = ObjectName("com.sun.management:type=DiagnosticCommand")

    private var recording: jdk.jfr.Recording? = null

    override fun nativeMemory(): DaemonDiagnostics.Outcome =
        (invoke("vmNativeMemory", "summary") ?: DaemonDiagnostics.Outcome.Unsupported("this runtime has no native memory command")).let { outcome ->
            if (outcome is DaemonDiagnostics.Outcome.Report && NMT_OFF in outcome.text) {
                DaemonDiagnostics.Outcome.Unsupported("native memory tracking is off: start the daemon's JVM with -XX:NativeMemoryTracking=summary")
            } else {
                outcome
            }
        }

    override fun trimNativeHeap(): DaemonDiagnostics.Outcome =
        invoke("systemTrimNativeHeap") ?: DaemonDiagnostics.Outcome.Unsupported("this runtime cannot trim the native heap (glibc on Linux only)")

    @Synchronized
    override fun startRecording(durationMs: Long): DaemonDiagnostics.Outcome {
        if (!jfrAvailable()) return DaemonDiagnostics.Outcome.Unsupported("this runtime has no flight recorder (module jdk.jfr)")
        if (recording?.state.let { it == jdk.jfr.RecordingState.RUNNING || it == jdk.jfr.RecordingState.DELAYED }) return DaemonDiagnostics.Outcome.Busy
        recording?.close()
        recording = null
        Files.createDirectories(diagDir)
        OwnerOnly.restrictDirectory(diagDir)
        val path = diagDir.resolve("daemon-${STAMP.format(Instant.ofEpochMilli(nowMs()))}.jfr")
        val settings = jdk.jfr.Configuration.getConfiguration("default").settings.toMutableMap()
        PRIVATE_EVENTS.forEach { settings["$it#enabled"] = "false" }
        val started =
            jdk.jfr.Recording(settings).apply {
                name = "daemon-diag"
                setToDisk(true)
                setDestination(path)
                duration = java.time.Duration.ofMillis(durationMs)
                start()
            }
        recording = started
        pruneOldRecordings()
        return DaemonDiagnostics.Outcome.Recording(path, nowMs() + durationMs)
    }

    @Synchronized
    override fun close() {
        recording?.let { r -> runCatching { if (r.state == jdk.jfr.RecordingState.RUNNING) r.stop() }; runCatching { r.close() } }
        recording = null
    }

    private fun invoke(
        operation: String,
        vararg args: String,
    ): DaemonDiagnostics.Outcome? {
        val server = ManagementFactory.getPlatformMBeanServer()
        if (!server.isRegistered(dcmd)) {
            return DaemonDiagnostics.Outcome.Unsupported("this runtime has no DiagnosticCommand MBean (module jdk.management)")
        }
        if (server.getMBeanInfo(dcmd).operations.none { it.name == operation }) return null
        val text = server.invoke(dcmd, operation, arrayOf<Any>(arrayOf(*args)), arrayOf(Array<String>::class.java.name)) as? String ?: ""
        return DaemonDiagnostics.Outcome.Report(if (text.length > MAX_REPORT_CHARS) text.take(MAX_REPORT_CHARS) + "\n(truncated)" else text)
    }

    private fun pruneOldRecordings() {
        val old =
            runCatching {
                Files.list(diagDir).use { s ->
                    s
                        .filter { RECORDING_NAME.matches(it.fileName.toString()) && Files.isRegularFile(it, LinkOption.NOFOLLOW_LINKS) }
                        .sorted()
                        .toList()
                }
            }.getOrDefault(emptyList())
        old.dropLast(KEEP_RECORDINGS - 1).forEach { runCatching { Files.deleteIfExists(it) } }
    }

    private fun jfrAvailable(): Boolean = runCatching { Class.forName("jdk.jfr.Recording") }.isSuccess

    companion object {
        private const val NMT_OFF = "Native memory tracking is not enabled"
        private const val MAX_REPORT_CHARS = 64 * 1024
        private const val KEEP_RECORDINGS = 5
        private val RECORDING_NAME = Regex("daemon-\\d{8}-\\d{6}-\\d{3}\\.jfr")
        private val PRIVATE_EVENTS = listOf("jdk.InitialEnvironmentVariable", "jdk.InitialSystemProperty", "jdk.SystemProcess")
        private val STAMP: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS").withZone(ZoneOffset.UTC)
    }
}
