package org.krost.unidrive.io

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class LogPathFramesTest {
    @Test
    fun `no message of the chain appears`() {
        val error = IllegalStateException("/Private/outer.txt", java.io.IOException("/Private/inner.txt"))
        error.addSuppressed(IllegalArgumentException("/Private/suppressed.txt"))

        val text = LogPath.frames(error)

        assertFalse("Private" in text, text)
        assertFalse(".txt" in text, text)
    }

    @Test
    fun `the class and the frames of each cause appear, the frames bounded`() {
        val error = IllegalStateException("outer", deep(40))

        val text = LogPath.frames(error)

        val parts = text.split("\nCaused by: ")
        assertEquals(2, parts.size, text)
        assertTrue(parts[0].startsWith("java.lang.IllegalStateException\n\tat "), text)
        assertTrue("the class and the frames of each cause appear" in parts[0], text)
        assertTrue(parts[1].startsWith("java.io.IOException\n\tat "), text)
        assertEquals(12, parts[1].lines().count { it.startsWith("\tat ") }, text)
    }

    @Test
    fun `a cause cycle ends`() {
        val first = RuntimeException("one")
        val second = RuntimeException("two", first)
        first.initCause(second)

        val text = LogPath.frames(first)

        assertEquals(1, text.split("\nCaused by: ").size - 1, text)
    }

    @Test
    fun `a long cause chain is cut`() {
        val error = generateSequence(RuntimeException()) { RuntimeException(it) }.take(30).last()

        assertEquals(8, LogPath.frames(error).split("\nCaused by: ").size)
    }

    private fun deep(levels: Int): java.io.IOException = if (levels == 0) java.io.IOException("inner") else deep(levels - 1)
}
