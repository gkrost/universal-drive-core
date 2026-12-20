package org.krost.unidrive.io

import org.junit.Assume.assumeFalse
import org.junit.Assume.assumeTrue
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.attribute.AclEntry
import java.nio.file.attribute.AclEntryPermission
import java.nio.file.attribute.AclEntryType
import java.nio.file.attribute.AclFileAttributeView
import kotlin.test.Test
import kotlin.test.assertEquals

/** gkrost/universal-drive-core#1172: one Win32 attribute read tells a name that is not there from one that cannot be read. */
class WindowsPathPresenceTest {
    private fun onWindows() = System.getProperty("os.name").orEmpty().contains("Windows")

    // Where kernel32 cannot be looked up, the call fails: the answer is UNASKED, never an exception.
    @Test
    fun `a call that cannot be made is unasked, not thrown`() {
        assumeFalse("off Windows", onWindows())
        assertEquals(WindowsPathPresence.Answer.UNASKED, WindowsPathPresence.of(TestScratch.directory("winpresence")))
    }

    @Test
    fun `a file and a folder are present`() {
        assumeTrue("Windows", onWindows())
        val dir = TestScratch.directory("winpresence")
        val file = dir.resolve("a.txt").also { it.toFile().writeText("x") }

        assertEquals(WindowsPathPresence.Answer.PRESENT, WindowsPathPresence.of(file))
        assertEquals(WindowsPathPresence.Answer.PRESENT, WindowsPathPresence.of(dir))
    }

    @Test
    fun `a missing name, a missing folder and a name below a file are absent`() {
        assumeTrue("Windows", onWindows())
        val dir = TestScratch.directory("winpresence")
        val file = dir.resolve("a.txt").also { it.toFile().writeText("x") }

        assertEquals(WindowsPathPresence.Answer.ABSENT, WindowsPathPresence.of(dir.resolve("missing.txt")))
        assertEquals(WindowsPathPresence.Answer.ABSENT, WindowsPathPresence.of(dir.resolve("no/such/folder.txt")))
        assertEquals(WindowsPathPresence.Answer.ABSENT, WindowsPathPresence.of(file.resolve("below.txt")))
    }

    @Test
    fun `a file whose attributes may not be read is neither present nor absent`() {
        assumeTrue("Windows", onWindows())
        val dir = TestScratch.directory("winpresence").resolve("locked")
        Files.createDirectories(dir)
        val file = dir.resolve(".unidrive.ignore").also { it.toFile().writeText("*\n") }
        val restore = denyReading(file)
        try {
            // An elevated runner reads through its own deny: nothing to tell apart there.
            assumeTrue("the deny denies here", runCatching { Files.readAttributes(file, "basic:size") }.isFailure)
            assertEquals(WindowsPathPresence.Answer.OTHER, WindowsPathPresence.of(file))
        } finally {
            restore()
        }
    }

    // Denies the owner the file's attributes, and the folder's listing that would grant them too; answers the restore.
    private fun denyReading(file: java.nio.file.Path): () -> Unit {
        val restores =
            listOf(file to listOf(AclEntryPermission.READ_DATA, AclEntryPermission.READ_ATTRIBUTES), file.parent to listOf(AclEntryPermission.READ_DATA))
                .map { (path, denied) ->
                    val view = Files.getFileAttributeView(path, AclFileAttributeView::class.java)
                    assumeTrue("an ACL view", view != null)
                    val original = view.acl
                    val deny = AclEntry.newBuilder().setType(AclEntryType.DENY).setPrincipal(view.owner).setPermissions(denied.toSet()).build()
                    view.acl = listOf(deny) + original
                    ({ view.acl = original })
                }
        return { restores.asReversed().forEach { it() } } // the folder first: the file's own restore reads its attributes
    }

    // A name Windows cannot spell, or a path through a file, cannot be there: absent, as before the one-call probe.
    @Test
    fun `an invalid name, an invalid path and a file in the way are absent`() {
        for (error in listOf(2, 3, 123, 161, 267)) assertEquals(WindowsPathPresence.Answer.ABSENT, WindowsPathPresence.answerFor(error), "error $error")
    }

    // Access denied, a share that does not answer (bad net path, bad net name) or a busy file: the name may be there.
    @Test
    fun `access denied and a share that does not answer are neither present nor absent`() {
        for (error in listOf(5, 32, 53, 67)) assertEquals(WindowsPathPresence.Answer.OTHER, WindowsPathPresence.answerFor(error), "error $error")
    }
}
