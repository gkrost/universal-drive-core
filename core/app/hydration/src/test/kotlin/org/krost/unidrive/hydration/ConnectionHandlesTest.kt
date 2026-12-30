package org.krost.unidrive.hydration

import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class ConnectionHandlesTest {
    private val handles = ConnectionHandles(limit = 1)

    private suspend fun open(id: String, read: Boolean = true): String =
        handles.admit("owner", id, { it.message }) {
            handles.register("owner", id, "/file", read)
            "ok"
        }

    @Test
    fun concurrent_open_reservations_share_the_cap() = runBlocking {
        val entered = kotlinx.coroutines.CompletableDeferred<Unit>()
        val finish = kotlinx.coroutines.CompletableDeferred<Unit>()
        val first = launch {
            handles.admit("owner", "pending", { error(it.message) }) {
                entered.complete(Unit)
                finish.await()
            }
        }
        entered.await()
        try {
            assertEquals("too_many_handles", open("parallel"))
            assertEquals("ok", handles.admit("other", "parallel", { it.message }) { "ok" })
        } finally {
            finish.complete(Unit)
        }
        first.join()
        assertEquals("ok", open("parallel"))
        handles.disconnect("owner")
        assertEquals("ok", open("after-disconnect"))
    }

    @Test
    fun open_read_past_the_handle_cap_is_refused() = runBlocking {
        handles.admit("owner", "pending", { error(it.message) }) {
            assertEquals("too_many_handles", open("another"))
        }
        assertEquals("ok", open("one"))
        assertEquals("ok", open("one"))
        assertEquals("too_many_handles", open("two"))
    }

    @Test
    fun read_scope_can_close_its_own_read_handle() = runBlocking {
        open("one")
        assertEquals("/file", handles.close("owner", "one", ownReadOnly = true))
        assertEquals("ok", open("two", read = false))
        assertNull(handles.close("owner", "two", ownReadOnly = true))
    }

    @Test
    fun read_scope_cannot_close_another_connections_handle() = runBlocking {
        open("one")
        assertNull(handles.close("other", "one", ownReadOnly = true))
        assertEquals("/file", handles.close("other", "one", ownReadOnly = false))
    }

    @Test
    fun a_registered_read_handle_does_not_satisfy_the_write_retry_guard() = runBlocking {
        val wide = ConnectionHandles(limit = 4)
        suspend fun open(id: String, read: Boolean) =
            wide.admit("owner", id, { it.message }) {
                wide.register("owner", id, "/file", read)
                "ok"
            }
        open("r", read = true)
        open("w", read = false)
        assertEquals(false, wide.hasWrite("owner", "r", "/file"))
        assertEquals(true, wide.hasWrite("owner", "w", "/file"))
    }

    private suspend fun ConnectionHandles.hold(connection: String, id: String, path: String, read: Boolean = true) =
        admit(connection, id, { error(it.message) }) { register(connection, id, path, read) }

    @Test
    fun `a renamed file is open under its new name, and the client's name still finds its write handle`() = runBlocking {
        val handles = ConnectionHandles()
        handles.hold("c", "h", "/dir/a", read = false)
        handles.hold("c", "near", "/dir2/a")
        handles.following("/dir", "/new") {}

        assertEquals(listOf(true, false, true), listOf("/new/a", "/dir/a", "/dir2/a").map(handles::isOpen))
        assertEquals(listOf(true, false), listOf("/dir/a", "/new/a").map { handles.hasWrite("c", "h", it) })
        assertEquals("/new/a", handles.close("c", "h", ownReadOnly = false))
        assertEquals(false, handles.isOpen("/new/a"))
    }

    @Test
    fun `a move that fails puts the names back as they were`() = runBlocking {
        val handles = ConnectionHandles()
        handles.hold("c", "once", "/a")
        handles.following("/a", "/b") {}
        handles.hold("c", "never", "/b")

        assertFailsWith<IllegalStateException> { handles.following("/b", "/c") { error("the copy is held") } }

        assertEquals(listOf(true, false), listOf("/b", "/c").map(handles::isOpen))
        assertEquals("/b", handles.close("c", "once", ownReadOnly = false))
        assertEquals("/b", handles.close("c", "never", ownReadOnly = false))
    }

    @Test
    fun `a handle that names its file anew follows that name`() = runBlocking {
        val handles = ConnectionHandles()
        handles.hold("c", "h", "/a")
        handles.following("/a", "/b") {}
        handles.hold("c", "h", "/b", read = false) // the open_write of the release, under the same id
        handles.following("/b", "/c") {}

        assertEquals(listOf(false, false, true), listOf("/a", "/b", "/c").map(handles::isOpen))
    }

    @Test
    fun `no name outlives the handle it belongs to`() = runBlocking {
        val handles = ConnectionHandles()
        handles.following("/closed", "/moved") {}
        assertEquals(0, handles.renamedCount)
        handles.hold("c", "h1", "/dir/a")
        handles.hold("c", "h2", "/dir/b")
        handles.hold("gone", "h3", "/dir/a")
        handles.following("/dir", "/new") {}
        assertEquals(3, handles.renamedCount)

        handles.close("c", "h1", ownReadOnly = false)
        assertEquals(2, handles.renamedCount)
        assertEquals(mapOf("h3" to "/new/a"), handles.disconnect("gone"))
        handles.disconnect("c")

        assertEquals(0, handles.renamedCount)
    }
}
