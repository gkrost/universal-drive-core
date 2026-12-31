package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import java.io.IOException
import kotlin.test.Test

/** #1811: a delete from the cloud takes what it names, never the folder above it. With the trash off. */
class EmptiedFolderStaysTest {
    private val d = cloudFolder("/d", "id-d")
    private val e = cloudFolder("/d/e", "id-e")
    private val x = cloudFile("/d/x", "x", "id-x")
    private val y = cloudFile("/d/e/y", "y", "id-y")

    // So many that the deletes of a test stay under the delete safeguard.
    private val others = (1..8).map { cloudFile("/keep$it", "k", "id-keep$it") }

    @Test
    fun `a folder emptied by a delete in the cloud stays here and is not deleted in the cloud`() =
        scenario(d, x) {
            nextPass(gone(x))
            quietPasses(3)
            assertSettled(listOf(d) + others)
        }

    @Test
    fun `every folder above the last file deleted in the cloud stays on both sides`() =
        scenario(d, e, y) {
            nextPass(gone(y))
            quietPasses(3)
            assertSettled(listOf(d, e) + others)
        }

    @Test
    fun `a folder deleted in the cloud with its files is removed here`() =
        scenario(d, e, x, y) {
            nextPass(gone(y, x, e, d))
            quietPasses(3)
            assertSettled(others)
        }

    @Test
    fun `a folder delete that the provider reports alone removes the folder with its files`() =
        scenario(d, e, x, y) {
            nextPass(gone(d))
            quietPasses(3)
            assertSettled(others)
        }

    @Test
    fun `a folder emptied first and deleted in the cloud later is removed here then`() =
        scenario(d, x) {
            nextPass(gone(x))
            nextPass(gone(d))
            quietPasses(3)
            assertSettled(others)
        }

    @Test
    fun `a delete that failed once leaves the folder when it goes through`() =
        scenario(d, x) {
            onDelete = { _, done -> if (!done) throw IOException("busy") }
            nextPass(gone(x))
            onDelete = { _, _ -> }
            quietPasses(3)
            assertSettled(listOf(d) + others)
        }

    private fun scenario(
        vararg items: CloudItem,
        then: suspend MoveTestMirror.() -> Unit,
    ) = runTest {
        withBothGathers {
            onDelete = { _, _ -> }
            sync(items.toList() + others)
            then()
        }
    }
}
