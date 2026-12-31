package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

class WaitingConflictCountTest {
    private val root = TestScratch.directory("waiting-count")
    private val db = StateDatabase(TestScratch.directory("waiting-count-db").resolve("state.db")).also { it.initialize() }
    private val modified = Instant.parse("2026-03-28T12:00:00Z")
    private val size = 8192

    @AfterTest
    fun tearDown() = db.close()

    private fun file(
        name: String,
        bytes: ByteArray,
    ): Path = Files.write(root.resolve(name), bytes).also { Files.setLastModifiedTime(it, FileTime.from(modified)) }

    private fun row(
        name: String,
        localSize: Long?,
        localMtime: Long? = modified.toEpochMilli(),
        remoteModified: Instant = modified.minusSeconds(60),
    ) = SyncEntry(
        path = "/$name",
        remoteId = "id-$name",
        remoteHash = null,
        remoteSize = size.toLong(),
        remoteModified = remoteModified,
        localMtime = localMtime,
        localSize = localSize,
        isFolder = false,
        isPinned = false,
        isHydrated = false,
        lastSynced = modified,
    )

    // Every recorded size, recorded time and cloud time a row of [name] can stand against.
    private fun rows(name: String): List<Pair<String, SyncEntry>> =
        listOf(null, 0L, 10L, size.toLong()).flatMap { localSize ->
            listOf(null, modified.toEpochMilli(), modified.toEpochMilli() + 1).flatMap { localMtime ->
                listOf(modified, modified.minusSeconds(60)).map { remoteModified ->
                    "$name size=$localSize mtime=$localMtime remote=$remoteModified" to row(name, localSize, localMtime, remoteModified)
                }
            }
        }

    @Test
    fun `a row without content counts exactly when its file holds user bytes`() {
        val contents = mapOf("stub" to ByteArray(size), "real" to ByteArray(size) { 1 }, "short" to ByteArray(10) { 1 }, "empty" to ByteArray(0))
        val counted = mutableListOf<String>()
        val expected = mutableListOf<String>()
        for ((name, bytes) in contents) {
            val file = file(name, bytes)
            val attrs = Files.readAttributes(file, BasicFileAttributes::class.java)
            for ((label, row) in rows(name)) {
                if (holdsUserBytes(file, attrs, row)) expected += label
                if (WaitingConflictCount(db, root).add(row)) counted += label
            }
        }
        assertEquals(expected, counted)
        assertEquals(true, expected.isNotEmpty())
    }

    @Test
    fun `a stub that is as it was recorded is not read`() {
        file("stub", ByteArray(size))
        val read = mutableListOf<String>()
        val count =
            WaitingConflictCount(db, root) { local, attrs, entry ->
                read += entry.path
                holdsUserBytes(local, attrs, entry)
            }

        assertEquals(false, count.add(row("stub", size.toLong())))
        assertEquals(emptyList(), read)
    }
}
