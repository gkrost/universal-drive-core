package org.krost.unidrive.sync

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * #265 E1: the cache layout moved from [SyncEngine]'s companion to the engine core's [HydrationCacheLayout]
 * (over [ProfileDiskName], the canonical-name rule the IPC socket shares). The folder of a profile must not
 * move with the module: on the same temp cache root, the delegating static, the engine-core object, and the
 * path derived through the socket side's canonical name all answer the same folder.
 */
class HydrationCacheLayoutTest {
    @Test
    fun `the cache root of a profile does not change with the module move`() {
        val cacheRoot = TestScratch.directory("ud-e1-cache-root")
        // Verbatim short key, the blank key (falls back to "default"), and a long key (hashes, archive#135).
        for (cacheKey in listOf("work", "", "a".repeat(100))) {
            val canonical = IpcServer.canonicalDiskName(cacheKey.ifBlank { "default" })

            assertEquals(
                cacheRoot.resolve("unidrive/hydration").resolve(canonical),
                SyncEngine.hydrationCacheRoot(cacheRoot, cacheKey),
                "SyncEngine static, cacheKey='$cacheKey'",
            )
            assertEquals(
                cacheRoot.resolve("unidrive/hydration").resolve(canonical),
                HydrationCacheLayout.hydrationCacheRoot(cacheRoot, cacheKey),
                "engine-core layout, cacheKey='$cacheKey'",
            )
            assertEquals(
                cacheRoot.resolve("unidrive/ignore-rules").resolve(canonical),
                SyncEngine.ignoreRuleFilesRoot(cacheRoot, cacheKey),
                "ignore rules root, cacheKey='$cacheKey'",
            )
        }
        assertEquals(HydrationCacheLayout.defaultHydrationCacheRoot(), SyncEngine.defaultHydrationCacheRoot())
    }

    /** The legacy migration runs the engine-core layout's own rule (pinned end to end on a temp dir). */
    @Test
    fun `the migrated legacy cache lands in the layout's canonical directory`() {
        val root = TestScratch.directory("ud-e1-cache-migration")
        val key = "e1-" + "x".repeat(90)
        val legacy = root.resolve("unidrive/hydration").resolve(key)
        Files.createDirectories(legacy)
        Files.writeString(legacy.resolve("marker.txt"), "keep")

        SyncEngine.migrateLegacyHydrationCacheRoot(root, key)

        assertEquals("keep", Files.readString(HydrationCacheLayout.hydrationCacheRoot(root, key).resolve("marker.txt")))
    }
}
