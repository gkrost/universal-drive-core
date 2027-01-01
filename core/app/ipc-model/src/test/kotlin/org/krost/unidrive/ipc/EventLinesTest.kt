package org.krost.unidrive.ipc

import kotlin.test.Test
import kotlin.test.assertEquals

/** The event lines whose shape the corpus does not pin, one test per rule. */
class EventLinesTest {
    @Test
    fun seq_follows_the_event_name_and_is_left_out_without_one() {
        assertEquals("""{"event":"hydrated","seq":4,"path":"/a","bytes":5}""", HydratedEvent(seq = 4, path = "/a", bytes = 5).encode())
        assertEquals("""{"event":"hydrated","path":"/a","bytes":5}""", HydratedEvent(path = "/a", bytes = 5).encode())
    }

    @Test
    fun a_full_view_invalidation_has_no_paths_and_a_listed_one_has_no_full() {
        assertEquals("""{"event":"view.invalidated","full":true}""", ViewInvalidatedEvent(full = true).encode())
        assertEquals("""{"event":"view.invalidated","paths":[]}""", ViewInvalidatedEvent(paths = emptyList()).encode())
        assertEquals(
            """{"event":"view.invalidated","paths":["/a","/b"],"moved":[{"from":"/a","to":"/b"}]}""",
            ViewInvalidatedEvent(paths = listOf("/a", "/b"), moved = listOf(MovedPath("/a", "/b"))).encode(),
        )
    }

    @Test
    fun a_completed_download_writes_what_it_served_in_the_order_of_the_open_reply() {
        assertEquals(
            """{"event":"completed","path":"/a","handle_id":"h","direction":"download","ok":true,"cache_path":"/c/a","excluded":true,"content_id":"c1","etag":"e1","size":9}""",
            CompletedEvent(path = "/a", handleId = "h", direction = "download", ok = true, cachePath = "/c/a", excluded = true, contentId = "c1", etag = "e1", size = 9).encode(),
        )
        assertEquals(
            """{"event":"completed","path":"/a","handle_id":"h","direction":"download","ok":true,"cache_path":"/c/a"}""",
            CompletedEvent(path = "/a", handleId = "h", direction = "download", ok = true, cachePath = "/c/a").encode(),
        )
    }

    @Test
    fun a_completed_upload_writes_landed_etag_and_content_id_only_when_set() {
        assertEquals(
            """{"event":"completed","path":"/a","handle_id":"h","direction":"upload","ok":true,"content_id":"c-up","landed_etag":"v-up"}""",
            CompletedEvent(path = "/a", handleId = "h", direction = "upload", ok = true, contentId = "c-up", landedEtag = "v-up").encode(),
        )
        assertEquals(
            """{"event":"completed","path":"/a","handle_id":"h","direction":"upload","ok":true}""",
            CompletedEvent(path = "/a", handleId = "h", direction = "upload", ok = true).encode(),
        )
    }

    @Test
    fun a_failed_event_writes_its_message_and_retry_flag_only_when_set() {
        assertEquals(
            """{"event":"failed","path":"/a","error":"provider_error","message":"m","retry_scheduled":true}""",
            FailedEvent(path = "/a", error = "provider_error", message = "m", retryScheduled = true).encode(),
        )
        assertEquals("""{"event":"failed","path":"/a","error":"busy"}""", FailedEvent(path = "/a", error = "busy").encode())
    }

    @Test
    fun the_enumerate_done_shapes_are_the_lines_clients_read() {
        assertEquals(
            """{"event":"enumerate.done","job_id":"j","ok":true,"upserted":0,"reaped":0,"complete":false}""",
            EnumerateDoneEvent(jobId = "j", ok = true, upserted = 0, reaped = 0, complete = false).encode(),
        )
        assertEquals("""{"event":"enumerate.done","job_id":"j","ok":false,"error":"shutdown"}""", EnumerateDoneEvent(jobId = "j", ok = false, error = "shutdown").encode())
        assertEquals(
            """{"event":"enumerate.done","job_id":"j","ok":false,"error":"provider_error","message":""}""",
            EnumerateDoneEvent(jobId = "j", ok = false, error = "provider_error", message = "").encode(),
        )
    }

    @Test
    fun lost_sentinels_carry_the_dropped_count() {
        assertEquals("""{"event":"lost","since_last":3}""", LostEvent(sinceLast = 3).encode())
        assertEquals("""{"event":"history.lost","since_last":3}""", HistoryLostEvent(sinceLast = 3).encode())
    }

    @Test
    fun the_refresh_done_shapes_are_the_lines_clients_read() {
        assertEquals("""{"event":"refresh.done","job_id":"j","ok":true}""", RefreshDoneEvent(jobId = "j", ok = true).encode())
        assertEquals(
            """{"event":"refresh.done","job_id":"j","ok":true,"force_delete_ignored":true}""",
            RefreshDoneEvent(jobId = "j", ok = true, forceDeleteIgnored = true).encode(),
        )
        assertEquals(
            """{"event":"refresh.done","job_id":"j","ok":false,"error":"shutdown"}""",
            RefreshDoneEvent(jobId = "j", ok = false, error = "shutdown").encode(),
        )
        assertEquals(
            """{"event":"refresh.done","job_id":"j","ok":false,"error":"engine_guard","message":"x\ny"}""",
            RefreshDoneEvent(jobId = "j", ok = false, error = "engine_guard", message = "x\ny").encode(),
        )
    }

    @Test
    fun the_state_dump_a_new_subscriber_gets_keeps_its_member_order() {
        assertEquals("""{"event":"sync_started","profile":"p","timestamp":"t"}""", SyncStartedEvent(profile = "p", timestamp = "t").encode())
        assertEquals(
            """{"event":"scan_progress","profile":"p","phase":"local","count":7,"timestamp":"t"}""",
            ScanProgressEvent(profile = "p", phase = "local", count = 7, timestamp = "t").encode(),
        )
        assertEquals("""{"event":"action_count","profile":"p","total":9,"timestamp":"t"}""", ActionCountEvent(profile = "p", total = 9, timestamp = "t").encode())
        assertEquals(
            """{"event":"action_progress","profile":"p","index":2,"total":9,"action":"upload","path":"/a","timestamp":"t"}""",
            ActionProgressEvent(profile = "p", index = 2, total = 9, action = "upload", path = "/a", timestamp = "t").encode(),
        )
    }
}
