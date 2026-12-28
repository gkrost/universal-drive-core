package org.krost.unidrive.internxt

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The `/files` index a poll reads lags a web-UI trash by an hour or more (#14): the trashed row arrives in the sync
 * stream with a bumped `updatedAt` but `status=EXISTS` and no `removed`/`deleted` flag, so nothing in the stream says
 * it is gone. The folder-contents endpoint reflects the same trash at once (measured live, #14's evidence): a changed
 * row the poll still sees as live is therefore verified against its parent folder's content, and a row the folder no
 * longer holds is delivered as a tombstone. A folder row is verified the same way. A content call that fails concludes
 * nothing — eventual reaping stays the answer then, as it is today.
 *
 * The decision is also reported (#1353): one line per reaped row names the stream's answer and the folder view's,
 * once per row and run, capped the way the shard hash reports are.
 */
class InternxtTrashReapTest {
    // The root's content without f1: the trash the /files index has not recorded yet.
    private val rootWithoutF1 = mapOf(ROOT to """{"children":[],"files":[]}""")

    @Test
    fun `a file the sync stream still reports as existing but its folder no longer holds is reaped`() =
        runTest {
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(fileRow("f1", "2026-10-01T10:05:00Z"))),
                    tree = rootWithoutF1,
                )

            val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

            val f1 = page.items.single { it.id == "f1" }
            assertTrue(f1.deleted, "the row the folder no longer holds is delivered as a tombstone: ${essence(f1)}")
            assertEquals("/f1.txt", f1.path, "the tombstone names the path the engine must reap")
            assertTrue(drive.other.any { it.contains("/drive/folders/content/$ROOT") }, "the parent folder was asked: ${drive.other}")
        }

    @Test
    fun `a file its folder still holds stays live even though the stream re-delivered it`() =
        runTest {
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(fileRow("f1", "2026-10-01T10:05:00Z"))),
                    tree = mapOf(ROOT to """{"children":[],"files":[${fileRow("f1", "2026-10-01T10:05:00Z")}]}"""),
                )

            val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

            assertFalse(page.items.single { it.id == "f1" }.deleted, "a modified file is not a deletion")
        }

    @Test
    fun `a folder the sync stream still reports as existing but its parent no longer holds is reaped`() =
        runTest {
            val drive =
                DriveMock(
                    folderPages = listOf(listOf(folder("d1", "Docs", ROOT))),
                    filePages = listOf(emptyList()),
                    tree = rootWithoutF1,
                )

            val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

            assertTrue(page.items.single { it.id == "d1" }.deleted, "the folder row the root no longer holds is a tombstone")
        }

    @Test
    fun `a parent listing that fails concludes nothing and the row stays live`() =
        runTest {
            for (status in listOf(500, 503, 404)) {
                val drive =
                    DriveMock(
                        folderPages = listOf(emptyList()),
                        filePages = listOf(listOf(fileRow("f1", "2026-10-01T10:05:00Z"))),
                        contentStatus = status,
                    )

                val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

                assertFalse(
                    page.items.single { it.id == "f1" }.deleted,
                    "a $status from the folder content must not reap anything (eventual reaping answers later)",
                )
            }
        }

    @Test
    fun `a poll that changed rows in many folders verifies only the first parents`() =
        runTest {
            val extra = 10
            val parents = InternxtProvider.MAX_LAGGED_DELETION_PARENTS + extra
            fun rowIn(
                parent: String,
                uuid: String,
            ) = """{"uuid":"$uuid","plainName":"$uuid","type":"txt","size":"1","folderUuid":"$parent",""" +
                """"status":"EXISTS","modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"2026-10-01T10:05:00Z"}"""
            val drive =
                DriveMock(
                    folderPages = listOf((0 until parents).map { folder("d$it", "D$it", ROOT) }),
                    filePages = listOf((0 until parents).map { rowIn("d$it", "f$it") }),
                )

            val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

            val contentCalls = drive.other.count { it.contains("/drive/folders/content/") }
            assertEquals(InternxtProvider.MAX_LAGGED_DELETION_PARENTS, contentCalls, "the verification is bounded: ${drive.other.size} calls")
            assertTrue(page.items.none { it.deleted }, "everything the folders hold stays live")
        }

    @Test
    fun `rows below one parent are verified with one content call and the parent is the row's own`() =
        runTest {
            // Two changed files in d1, one in root, one already tombstoned by the stream (no check needed).
            fun rowInD1(
                uuid: String,
                updatedAt: String,
                status: String = "EXISTS",
            ) = """{"uuid":"$uuid","plainName":"$uuid","type":"txt","size":"1","folderUuid":"d1",""" +
                """"status":"$status","modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"$updatedAt"}"""
            val feed =
                listOf(
                    fileRow("fa", "2026-10-01T10:05:00Z"),
                    rowInD1("fd", "2026-10-01T10:06:00Z"),
                    rowInD1("fe", "2026-10-01T10:07:00Z"),
                    rowInD1("ft", "2026-10-01T10:08:00Z", status = "TRASHED"),
                )
            val drive =
                DriveMock(
                    folderPages = listOf(listOf(folder("d1", "Docs", ROOT))),
                    filePages = listOf(feed),
                    // d1 still holds fd and fe (ft with it, whatever the index says — it is a tombstone already);
                    // root still holds nothing at all (fa reaped).
                    tree =
                        mapOf(
                            ROOT to """{"children":[${folder("d1", "Docs", ROOT)}],"files":[]}""",
                            "d1" to """{"children":[],"files":[${rowInD1("fd", "2026-10-01T10:06:00Z")},${rowInD1("fe", "2026-10-01T10:07:00Z")}]}""",
                        ),
                )

            val page = provider(drive.engine).delta("2026-10-01T09:00:00Z", null, quiet())

            assertTrue(page.items.single { it.id == "fa" }.deleted, "fa is gone from the root")
            assertFalse(page.items.single { it.id == "fd" }.deleted, "fd is still in its folder")
            assertFalse(page.items.single { it.id == "fe" }.deleted, "fe is still in its folder")
            assertTrue(page.items.single { it.id == "ft" }.deleted, "the stream's own tombstone stays one")
            val contentCalls = drive.other.count { it.contains("/drive/folders/content/") }
            assertEquals(2, contentCalls, "one call per distinct parent (root and d1): ${drive.other}")
        }

    // ---- the decision gets its line (#1353) ---------------------------------------------------------------------------

    private inline fun <T> capturingProviderLog(block: (ListAppender<ILoggingEvent>) -> T): T {
        val logger = LoggerFactory.getLogger(InternxtProvider::class.java) as ch.qos.logback.classic.Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        try {
            return block(appender)
        } finally {
            logger.detachAppender(appender)
            appender.stop()
        }
    }

    private fun reapLines(
        appender: ListAppender<ILoggingEvent>,
        level: Level,
    ) = appender.list.filter { it.level == level }.map { it.formattedMessage }

    @Test
    fun `a reaped row is logged once with the stream answer and the folder answer`() =
        runTest {
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(fileRow("f1", "2026-10-01T10:05:00Z"))),
                    tree = rootWithoutF1,
                )
            val p = provider(drive.engine)

            capturingProviderLog { appender ->
                val first = p.delta("2026-10-01T10:00:00Z", null, quiet())
                assertTrue(first.items.single { it.id == "f1" }.deleted, "the row is reaped at all")
                assertEquals(1, reapLines(appender, Level.INFO).size, "the first report is one INFO line")
                assertEquals(1, reapLines(appender, Level.DEBUG).count { it.startsWith("row f1 (") }, "and its clear twin at DEBUG")
                // A poll's rewind window re-delivers the row while the index still lags: the check reaps it again.
                p.delta("2026-10-01T10:00:00Z", null, quiet())

                val infos = reapLines(appender, Level.INFO)
                assertEquals(1, infos.size, "one line for the decision, also across polls: $infos")
                val line = infos.single()
                assertTrue("f1" in line, "the row is named: $line")
                assertTrue("the sync stream reports it live" in line, "the stream answer: $line")
                assertTrue("its folder does not hold it" in line, "the folder answer: $line")
                assertTrue("delivered as deleted" in line, "the outcome: $line")
                assertTrue("changes again" in line && "full gather" in line, "the way back is said: $line")
                assertEquals(2, reapLines(appender, Level.DEBUG).count { it.startsWith("row f1 (") }, "the re-delivery adds a DEBUG line only")
            }
        }

    @Test
    fun `a row its folder holds only as a tombstone is reported with the folder's status, deleted and removed`() =
        runTest {
            // The restored-row shape of #1353: the stream says live, the folder view still holds the row with deleted=true.
            val heldTombstoned =
                """{"uuid":"f1","plainName":"f1","type":"txt","size":"1","folderUuid":"root","status":"EXISTS",""" +
                    """"deleted":true,"removed":false,"modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"2026-10-01T10:05:00Z"}"""
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(fileRow("f1", "2026-10-01T10:05:00Z"))),
                    tree = mapOf(ROOT to """{"children":[],"files":[$heldTombstoned]}"""),
                )

            capturingProviderLog { appender ->
                val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

                assertTrue(page.items.single { it.id == "f1" }.deleted, "held only as a tombstone is as gone as not held")
                val line = reapLines(appender, Level.INFO).single()
                assertTrue("status=EXISTS deleted=true removed=false" in line, "the folder answer names its fields: $line")
            }
        }

    @Test
    fun `when the reap report cap is reached one line says so and further rows stay quiet`() =
        runTest {
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages =
                        listOf(
                            listOf(
                                fileRow("f1", "2026-10-01T10:05:00Z"),
                                fileRow("f2", "2026-10-01T10:06:00Z"),
                                fileRow("f3", "2026-10-01T10:07:00Z"),
                            ),
                        ),
                    tree = rootWithoutF1,
                )
            val p = provider(drive.engine)
            p.reapReports.cap = 2

            capturingProviderLog { appender ->
                p.delta("2026-10-01T10:00:00Z", null, quiet())
                p.delta("2026-10-01T10:00:00Z", null, quiet())

                val infos = reapLines(appender, Level.INFO)
                assertEquals(3, infos.size, "two row reports, then ONE cap message, nothing for the rest: $infos")
                assertTrue("f1" in infos[0] && "f2" in infos[1], "the first rows are reported in order: $infos")
                assertTrue("reported 2 rows" in infos[2], "the cap is named: ${infos[2]}")
            }
        }

    @Test
    fun `the report line names the row's own name, not only its uuid`() =
        runTest {
            // The harness's fileRow makes plainName and uuid the same word; this row keeps them apart, so the
            // assertion cannot pass on the uuid alone.
            val namedRow =
                """{"uuid":"f1","plainName":"Trashprobe.txt","type":"txt","size":"1","folderUuid":"root","status":"EXISTS",""" +
                    """"modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"2026-10-01T10:05:00Z"}"""
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(namedRow)),
                    tree = rootWithoutF1,
                )

            capturingProviderLog { appender ->
                provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

                val line = reapLines(appender, Level.INFO).single()
                assertTrue("row f1 (${LogPath.of("Trashprobe.txt")})" in line, "the uuid leads and the hash of the row's own name follows: $line")
                assertTrue("Trashprobe" !in line, "no clear name at INFO: $line")
                val clear = reapLines(appender, Level.DEBUG)
                assertTrue(clear.any { "row f1 (Trashprobe.txt)" in it }, "the clear name is at DEBUG: $clear")
            }
        }

    @Test
    fun `a row with neither plainName nor name is reported as one without a name`() =
        runTest {
            val namelessRow =
                """{"uuid":"f1","type":"txt","size":"1","folderUuid":"root","status":"EXISTS",""" +
                    """"modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"2026-10-01T10:05:00Z"}"""
            val drive =
                DriveMock(
                    folderPages = listOf(emptyList()),
                    filePages = listOf(listOf(namelessRow)),
                    tree = rootWithoutF1,
                )

            capturingProviderLog { appender ->
                provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

                val line = reapLines(appender, Level.INFO).single()
                assertTrue("row f1 (no name)" in line, "the uuid still leads, the name slot says so: $line")
            }
        }

    @Test
    fun `a folder row its parent holds only as a tombstone is reported with the folder view's fields`() =
        runTest {
            val heldTombstoned =
                """{"uuid":"d1","plainName":"Docs","parentUuid":"root","status":"EXISTS","deleted":true,"removed":false,""" +
                    """"modificationTime":"2026-09-01T10:00:00.123Z","updatedAt":"2026-10-01T10:05:00Z"}"""
            val drive =
                DriveMock(
                    folderPages = listOf(listOf(folder("d1", "Docs", ROOT))),
                    filePages = listOf(emptyList()),
                    tree = mapOf(ROOT to """{"children":[$heldTombstoned],"files":[]}"""),
                )

            capturingProviderLog { appender ->
                val page = provider(drive.engine).delta("2026-10-01T10:00:00Z", null, quiet())

                assertTrue(page.items.single { it.id == "d1" }.deleted, "held only as a tombstone is as gone as not held")
                val line = reapLines(appender, Level.INFO).single()
                assertTrue("row d1 (${LogPath.of("Docs")})" in line, "the folder row is named by the hash of its name: $line")
                assertTrue("status=EXISTS deleted=true removed=false" in line, "the folder answer names its fields: $line")
            }
        }
}
