package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1324: recording retention deletes only daemon-named regular files and only after a recording has started. */
class DaemonRecordingRetentionTest {
    private fun names(dir: Path): Set<String> = Files.list(dir).use { s -> s.map { it.fileName.toString() }.toList().toSet() }

    private fun daemonNames(): List<String> = (1..4).map { "daemon-20260101-00000$it-000.jfr" }

    private fun withDir(block: (Path) -> Unit) {
        val dir = TestScratch.directory("daemon-retention")
        try {
            block(dir)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    private fun start(
        dir: Path,
        nowMs: Long = 1_800_000_000_000L,
    ): Pair<JvmDaemonDiagnostics, DaemonDiagnostics.Outcome> {
        val jvm = JvmDaemonDiagnostics(dir, { nowMs })
        return jvm to jvm.startRecording(600_000L)
    }

    @Test
    fun `a foreign jfr file is never pruned when daemon recordings exceed the keep count`() =
        withDir { dir ->
            (daemonNames() + "daemon-20260101-000005-000.jfr").forEach { Files.writeString(dir.resolve(it), "d") }
            Files.writeString(dir.resolve("00-investigation.jfr"), "mine")
            val (jvm, out) = start(dir)
            try {
                assertTrue(out is DaemonDiagnostics.Outcome.Recording, "$out")
                assertTrue("00-investigation.jfr" in names(dir), names(dir).toString())
                assertTrue("daemon-20260101-000001-000.jfr" !in names(dir), "the oldest daemon recording is pruned")
            } finally {
                jvm.close()
            }
        }

    @Test
    fun `files with other names or similar prefixes and directories named like recordings survive pruning`() =
        withDir { dir ->
            val keep =
                listOf("daemon-notes.jfr", "daemon-20260101-000001-000.jfr.bak", "xdaemon-20260101-000001-000.jfr", "daemon-2026-1.jfr", "daemon.log")
            keep.forEach { Files.writeString(dir.resolve(it), "x") }
            Files.createDirectory(dir.resolve("daemon-20250101-000001-000.jfr"))
            Files.writeString(dir.resolve("daemon-20250101-000001-000.jfr/inner.txt"), "x")
            daemonNames().forEach { Files.writeString(dir.resolve(it), "d") }
            val (jvm, out) = start(dir)
            try {
                assertTrue(out is DaemonDiagnostics.Outcome.Recording, "$out")
                val left = names(dir)
                keep.forEach { assertTrue(it in left, "$it deleted: $left") }
                assertTrue("daemon-20250101-000001-000.jfr" in left)
                assertTrue(Files.exists(dir.resolve("daemon-20250101-000001-000.jfr/inner.txt")))
            } finally {
                jvm.close()
            }
        }

    @Test
    fun `a symlink named like a recording is neither deleted nor followed`() =
        withDir { dir ->
            val outside = TestScratch.directory("daemon-retention-outside")
            try {
                val target = outside.resolve("precious.jfr")
                Files.writeString(target, "precious")
                val link = dir.resolve("daemon-20250101-000001-000.jfr")
                Files.createSymbolicLink(link, target)
                daemonNames().forEach { Files.writeString(dir.resolve(it), "d") }
                val (jvm, out) = start(dir)
                try {
                    assertTrue(out is DaemonDiagnostics.Outcome.Recording, "$out")
                    assertTrue(Files.isSymbolicLink(link), "the link stays")
                    assertEquals("precious", Files.readString(target))
                } finally {
                    jvm.close()
                }
            } finally {
                outside.toFile().deleteRecursively()
            }
        }

    @Test
    fun `a recording that fails to start prunes nothing`() =
        withDir { dir ->
            val now = 1_800_000_000_000L
            val stamp = java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS").withZone(java.time.ZoneOffset.UTC).format(java.time.Instant.ofEpochMilli(now))
            daemonNames().plus("daemon-20260101-000005-000.jfr").forEach { Files.writeString(dir.resolve(it), "d") }
            Files.createDirectory(dir.resolve("daemon-$stamp.jfr"))
            Files.writeString(dir.resolve("daemon-$stamp.jfr/blocker"), "x")
            val before = names(dir)
            val jvm = JvmDaemonDiagnostics(dir, { now })
            try {
                val failed = runCatching { jvm.startRecording(600_000L) }
                assertTrue(failed.isFailure, "the blocked destination makes the start fail: ${failed.getOrNull()}")
                assertEquals(before, names(dir), "a failed start leaves every file in place")
            } finally {
                jvm.close()
            }
        }

    @Test
    fun `a start in a diag directory that does not exist yet creates it and writes only its own recording`() =
        withDir { dir ->
            val (jvm, out) = start(dir.resolve("fresh"))
            try {
                assertTrue(out is DaemonDiagnostics.Outcome.Recording, "$out")
                assertEquals(1, names(dir.resolve("fresh")).size)
            } finally {
                jvm.close()
            }
        }
}
