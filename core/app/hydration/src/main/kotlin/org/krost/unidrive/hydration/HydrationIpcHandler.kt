package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.serialization.json.Json
import org.krost.unidrive.hydration.DeleteSweepAuthorizations.DeleteSweepAuth
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.CancelledReply
import org.krost.unidrive.ipc.ClearedReply
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.HandleStatusReply
import org.krost.unidrive.ipc.LastSyncedReply
import org.krost.unidrive.ipc.LocateReply
import org.krost.unidrive.ipc.MatchesLocalReply
import org.krost.unidrive.ipc.MkdirReply
import org.krost.unidrive.ipc.NotEmptyReply
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.ipc.ParentGoneResolvedReply
import org.krost.unidrive.ipc.SpentReply
import org.krost.unidrive.ipc.StatReply
import org.krost.unidrive.sync.PathNormalizer
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Translates IpcServer JSON-line requests to Hydration verb calls
 * and back. Answers the 26 verbs of [VERBS] on the IpcServer; the per-connection
 * id used in the Hydration API is the IpcServer's per-client opaque
 * connection identifier (passed by the caller of handle()).
 *
 * Wire format (all JSON):
 *   Paths:      every logical path field (path, old_path, new_path, prefix) is validated before
 *               the verb runs: a `.` or `..` segment, a control character (NUL included), an
 *               empty segment other than that of a leading or trailing slash, or a segment
 *               longer than 255 UTF-16 units answers {"ok":false,"error":"invalid_path"}.
 *               mkdir, create and rename also answer invalid_path for a new name the host's file
 *               system cannot hold, and every verb for a path whose cache file would not lie inside
 *               the profile's hydration cache folder.
 *   open_read   request:  {"verb":"hydration.open_read","handle_id":"...","path":"/foo"}
 *   open_read   reply ok: {"ok":true,"cache_path":"/home/.../foo.txt"[,"content_id":"..."][,"etag":"..."]}
 *                         content_id (gkrost/unidrive-cli#171): the name of the bytes served, as hydration.list hands it out, where
 *                         they are the version the row records (no unsynced edit, not a kept-local copy); absent otherwise.
 *                         etag (gkrost/unidrive-cli#707): by the same rule, the row's etag as hydration.list hands it out for
 *                         the version served, which a client may send back as open_write's base_etag; absent otherwise.
 *                         daemon.status lists "hydration.open_read_etag" in capabilities on an engine that sends it.
 *                         size (gkrost/unidrive-cli#445, "hydration.open_read_size" in capabilities): the length in bytes of the file at
 *                         cache_path, measured on it when the reply is made, whatever it holds (an unsynced edit's, a kept-local copy's);
 *                         absent only if the file cannot be measured. No other open reply carries it.
 *   open_read   reply err:{"ok":false,"error":"<message>"}
 *                         an excluded cloud item answers with the `excluded` token without a download,
 *                         even if a warm cache copy exists.
 *               "async":true (gkrost/unidrive-cli#445 item 7, "hydration.open_read_async" in capabilities): the reply comes at once,
 *                         {"ok":true,"queued":true,"handle_id":"...","path":"..."}, and the outcome is the handle's `completed`
 *                         event (direction download): ok with the members of the reply above (cache_path, content_id, etag,
 *                         size), or ok:false with the token the reply above would carry (a failed download and a cancel that
 *                         reached the download also send `failed` before it, as today). Exactly one completed per async read,
 *                         which handle_status also answers. Refused in the reply only: missing_handle_id, invalid_handle_id,
 *                         missing_path, invalid_path, invalid_async (the member is not a flag), and busy for a handle id an
 *                         async read of the same connection holds already. The completed goes to every subscriber, as every event.
 *                         A cancel, a close_read of the handle and the connection closing end it with `cancelled`.
 *   open_write  request:  {"verb":"hydration.open_write"[,"handle_id":"..."],"path":"/foo","cache_path":"/home/.../foo.txt"[,"base_etag":"..."][,"mtime_ms":N]}
 *               handle_id absent: the daemon issues the id and the reply adds ,"handle_id":"dh-<run>-<n>".
 *               A retry of that open on the same connection, for the same path, still without handle_id, while that
 *               reply has not been returned, is the same open: the same id, no second registration.
 *               A client-named id that starts with dh- answers {"ok":false,"error":"invalid_handle_id"} (every verb that opens a handle).
 *               mtime_ms (OPTIONAL, gkrost/unidrive-cli#949, "hydration.open_write_mtime" in capabilities): the client's set time in
 *               epoch ms, stamped on the cache copy before the upload is queued; not a whole number in years 0001-9999 UTC answers
 *               {"ok":false,"error":"invalid_mtime_ms"} before anything is changed or queued.
 *   open_write  reply:    same as open_read; base_etag (OPTIONAL) is the etag the client
 *                         observed at list/open time — a mismatch refuses the write with
 *                         {"ok":false,"error":"conflict"} before any upload starts.
 *                         An excluded path (exclude_patterns match) answers
 *                         {"ok":true,"cache_path":"...","excluded":true} and emits a
 *                         `skipped` event instead of running an upload.
 *                         cache_path must lie inside the profile's hydration cache
 *                         folder (the path create / open_write_begin / open_read hand
 *                         out, in any spelling); otherwise {"ok":false,"error":"invalid_path"},
 *                         before anything is changed or queued.
 *   close_handle request: {"verb":"hydration.close_handle","handle_id":"..."}
 *   close_handle reply:   {"ok":true}
 *   hydrate     request:  {"verb":"hydration.hydrate","path":"/foo"}
 *   hydrate     reply:    {"ok":true} or {"ok":false,"error":"<message>"}
 *   While the daemon is paused (daemon.pause) open_read and hydrate answer {"ok":false,"error":"paused"} for a
 *   file that is not in the cache: nothing is started and nothing waits (a file in the cache is served as usual).
 *   matches_local request: {"verb":"hydration.matches_local","path":"/foo.txt","local_path":"C:\\Users\\me\\foo.txt"}
 *               (archive#1219) Whether the PLAIN file at local_path (an absolute path of this computer; a cloud
 *               placeholder would be recalled by the read) holds exactly the bytes of the cloud copy of path, proven
 *               WITHOUT downloading that copy: the size, the row's content hash (OneDrive quickXor), the SHA-256 the engine
 *               recorded for bytes it wrote or sent itself, or the provider's stored-object proof (Internxt: the hash of the
 *               ciphertext of the local file under the file's own key). Full scope only: it reads a file the caller names.
 *               reply:    {"ok":true,"result":"same","method":"<m>"}      a real comparison found them equal
 *                         {"ok":true,"result":"differs","method":"<m>"}   a real comparison found them different
 *                         {"ok":true,"result":"unknown","reason":"<r>"}   no proof is possible here: NEVER a difference; fall back to
 *                                                                          a download and a byte compare. reasons: unknown_path,
 *                                                                          no_cloud_copy, no_proof, paused, proof_failed
 *                         {"ok":false,"error":"invalid_local_path"}       not an absolute path of this computer
 *                         {"ok":false,"error":"local_file_unreadable"}    not a regular file, or unreadable
 *                         {"ok":false,"error":"missing_local_path"}
 *               m: size, quickxor, sha256, recorded-sha256, internxt-shard-hash, empty. No reply carries a hash value.
 *   dehydrate   request:  {"verb":"hydration.dehydrate","path":"/foo"}
 *   dehydrate   reply:    {"ok":true} or {"ok":false,"error":"busy"} or {"ok":false,"error":"<message>"}
 *   stat        (gkrost/unidrive-cli#415) request:  {"verb":"hydration.stat","path":"/foo.txt"}
 *               One row without the folder listing: the entry `hydration.list` answers for the path, under
 *               `entry` with the same field names and shapes, so a client reuses its list-entry parser. Read
 *               from the row state.db holds; nothing is fetched from the provider.
 *               reply:    {"ok":true,"entry":{...one hydration.list entry...}}
 *                         {"ok":false,"error":"unknown_path"}        no row for the path
 *                         {"ok":false,"error":"<msg>"}              EIO
 *               daemon.status lists "hydration.stat" in capabilities on an engine that answers it.
 *
 *   locate     (gkrost/unidrive-cli#632) request: {"verb":"hydration.locate","remote_ids":["id1","id2",...]}
 *               Where the items with the given remote ids are now, one answer per id in request order. The STATE of an
 *               item is what the provider answers by its id (an item another client moved still answers, under its new
 *               parent); the path shown is what this daemon's rows hold and can lag such a move until the next listing.
 *               At most [LOCATE_MAX_IDS] ids answer in one request; more refuse with "too_many_ids".
 *               reply:    {"ok":true,"items":[
 *                          {"remote_id":"...","state":"listed","path":"/current/path"|"null"[,"is_folder":true|false]},
 *                          {"remote_id":"...","state":"trashed"[,"is_folder":true|false]},
 *                          {"remote_id":"...","state":"unknown"}]}
 *                         "path" is null when no row of this daemon names the id; "is_folder" only where the provider's
 *                         or the rows' word exists.
 *                         A provider that cannot answer by id falls back to the rows: a live row answers listed, no row unknown.
 *                         {"ok":false,"error":"missing_remote_ids"}   the member is absent or not an array of strings
 *                         {"ok":false,"error":"too_many_ids"}            more than [LOCATE_MAX_IDS] ids
 *                         {"ok":false,"error":"<msg>"}                   the provider could not be asked
 *               daemon.status lists "hydration.locate" in capabilities on an engine that answers it.
 *
 *   mkdir       request:  {"verb":"hydration.mkdir","path":"/foo"[,"parents":true]}
 *               reply:    {"ok":true}
 *                         {"ok":true,"existed":true}                "parents":true only: the folder was there already
 *                         {"ok":false,"error":"path_exists"}        without "parents":true: the folder is there already (EEXIST),
 *                                                                   also when the provider refused the create with 409 and the
 *                                                                   folder the drive has at the path was adopted into its row
 *                         {"ok":false,"error":"path_is_file"}       a file is at the path or above it (with "parents":true,
 *                                                                   or when the drive's 409 answers that a file holds the name)
 *               "parents":true (gkrost/unidrive-cli#445) is mkdir -p: the missing folders above the path are made, and the call is
 *               idempotent; concurrent calls for one path share one run. Without it nothing changes. An engine that does not know
 *               the field ignores it (a missing parent is then parent_not_found, and the reply has no "existed").
 *                         {"ok":false,"error":"parent_not_found"}   ENOENT
 *                         {"ok":false,"error":"outside_scope"}      path outside the profile's sync_path set
 *                         {"ok":false,"error":"<msg>"}              EIO
 *
 *   unlink      request:  {"verb":"hydration.unlink","path":"/foo.txt"[,"sweep_total":N]}
 *                         sweep_total (gkrost/unidrive-cli#851, "hydration.sweep_progress" in capabilities): a released
 *                         hold's drain marks each delete it sends with the hold's size, and the daemon reports the
 *                         sweep's progress in daemon.status `delete_sweep`. Absent, the delete is an ordinary one and
 *                         the sweep, if any, is untouched; a value past DeleteSweepProgress.SWEEP_TOTAL_MAX reads as
 *                         absent.
 *               reply:    {"ok":true}
 *                         {"ok":false,"error":"busy"}               the upload is in flight (archive#87)
 *                         {"ok":false,"error":"path_is_folder"}     EISDIR
 *                         {"ok":false,"error":"<msg>"}              EIO
 *
 *   rmdir       request:  {"verb":"hydration.rmdir","path":"/foo"[,"recursive":true[,"discard_local":true][,"sweep_total":N]]}
 *                         sweep_total as unlink's: one rmdir, recursive or not, is one item, like the client counts it.
 *               reply:    {"ok":true}
 *                         {"ok":false,"error":"path_is_file"}       ENOTDIR
 *                         {"ok":false,"error":"not_empty"[,"reason":"..."][,"child":"..."]}
 *                                                                   ENOTEMPTY: alive rows below (plain), or a file
 *                                                                   below holds bytes only this computer has (recursive, archive#1035;
 *                                                                   not with discard_local, gkrost/unidrive-cli#445).
 *                                                                   reason and child (gkrost/unidrive-cli#717): why the folder was
 *                                                                   refused and one child the engine names, where the refusal knows
 *                                                                   them; daemon.status lists "hydration.rmdir_not_empty_reason" in
 *                                                                   capabilities on an engine that sends them.
 *                         {"ok":false,"error":"busy"}               an upload below is in flight (archive#87)
 *                         {"ok":false,"error":"<msg>"}              EIO
 *
 *   name_clash  (gkrost/unidrive-cli#24) create, mkdir, open_write, open_write_begin, rename, unlink and rmdir answer
 *               {"ok":false,"error":"name_clash","sibling":"..."[,"reason":"unsynced_bytes"]} when the path names a name, or a folder above it, by another Unicode
 *               spelling (composed / decomposed) than the one a client used for it first — recorded in state.db, so a
 *               daemon restart keeps it: both are one row and one cloud path, so the second would overwrite or delete
 *               the first. Rename one of them.
 *
 *   refuse_name (gkrost/unidrive-cli#24) request: {"verb":"hydration.refuse_name","path":"/café.txt"[,"sibling":"café.txt"]}
 *               the client does not upload this file: another file of its folder (sibling, its name as spelled on disk) is the
 *               same name after NFC. Kept as a row blocked by name (blocked:"name_collides_after_normalisation" in list,
 *               uploads.blocked in daemon.status); never pending, never replayed. Idempotent.
 *               reply:    {"ok":true}
 *                         {"ok":false,"error":"path_exists"}        the cloud has the name: its row is not marked
 *                         {"ok":false,"error":"path_is_folder"}     only files are refused this way
 *                         {"ok":false,"error":"parent_not_found"}   no folder row above it
 *                         {"ok":false,"error":"read_only"|"outside_scope"|"invalid_path"}
 *               request:  {"verb":"hydration.refuse_name","path":"/café.txt","clear":true}  the clash is over
 *               reply:    {"ok":true,"cleared":true|false}   false: there was no such refusal (idempotent)
 *               daemon.status lists "hydration.refuse_name" in capabilities on an engine that answers it.
 *
 *   create      request:  {"verb":"hydration.create",["handle_id":"...",]"path":"/foo.txt"[,"create_parents":true]}
 *               create_parents (gkrost/unidrive-cli#445, "hydration.create_parents" in capabilities): the folders above the path are made
 *               as mkdir with "parents":true makes them (idempotent, one run per folder); a file at or above the parent answers
 *               {"ok":false,"error":"path_is_file"}. Without it a missing or non-folder parent is parent_not_found.
 *               (handle_id absent: the daemon issues it, as for open_write)
 *               reply:    {"ok":true,"cache_path":"/home/.../foo.txt","handle_id":"..."}
 *                         (an excluded path adds ,"excluded":true — accepted, never uploaded)
 *                         {"ok":false,"error":"parent_not_found"}   ENOENT
 *                         {"ok":false,"error":"path_exists"}        EEXIST
 *                         {"ok":false,"error":"outside_scope"}      path outside the profile's sync_path set
 *                         {"ok":false,"error":"<msg>"}              EIO
 *
 *   rename      request:  {"verb":"hydration.rename","old_path":"/a","new_path":"/b"[,"replace":true][,"create_parents":true]}
 *               create_parents (gkrost/unidrive-cli#445): as for create, for the folders above new_path; a file in the way is path_is_file.
 *               reply:    {"ok":true}
 *                         {"ok":false,"error":"old_path_not_found"}    ENOENT
 *                         {"ok":false,"error":"new_parent_not_found"}  ENOENT
 *                         {"ok":false,"error":"new_path_exists"}       EEXIST (also a provider 409 on the move, gkrost/unidrive-cli#445)
 *                         {"ok":false,"error":"outside_scope"}         either end outside the profile's sync_path set
 *                         {"ok":false,"error":"<msg>"}                 EIO
 *                         replace (OPTIONAL, default false) is POSIX
 *                         overwrite-if-exists for a FILE destination: the
 *                         existing destination is deleted first (same delete
 *                         path as unlink — trash/undo semantics), then the
 *                         source takes its place. With replace, an
 *                         open_write upload of the source or the destination
 *                         that is still queued or running refuses the rename
 *                         with {"ok":false,"error":"busy"} (nothing touched):
 *                         retry after the "completed" event for that handle.
 *
 *   open_write_begin accepts "create_parents":true (gkrost/unidrive-cli#445) and ignores it: it never makes a file or a folder.
 *   open_write_begin request: {"verb":"hydration.open_write_begin","path":"/foo"}  [,"handle_id":"wh-N"]  reply ok: {"ok":true,"cache_path":"..."}  errs: unknown_path / path_is_folder / outside_scope
 *
 *   cancel      request:  {"verb":"hydration.cancel","path":"/foo"[,"handle_id":"h1"]}
 *               reply:    {"ok":true,"cancelled":true}    a queued/running upload, or a wait for a download, was aborted
 *                         {"ok":false,"error":"cancelled"} → the aborted upload's Completed carries this token
 *                         {"ok":true,"cancelled":false}    nothing in flight (idempotent)
 *                         Aborts every in-flight submission for the path (waiting, running,
 *                         or in retry backoff); the caller follows with the row-level verb
 *                         (unlink/rename) for the path itself.
 *                         (gkrost/unidrive-cli#23) It also ends every open_read and hydrate waiting for the path's
 *                         download; with handle_id only the open_read of that handle id, and no upload. Each one answers
 *                         {"ok":false,"error":"cancelled"} (open_read also with failed and completed events carrying the
 *                         token, hydrate with the failed event). The download stops when nobody waits for it any more: its
 *                         partial bytes go, the row stays not hydrated and without an error. A connection that closes
 *                         ends its own waits the same way.
 *                         An async open_read (gkrost/unidrive-cli#445 item 7) the cancel names is ended wherever it is, also
 *                         before it waits for a download; its completed carries `cancelled`.
 *                         daemon.status lists "hydration.cancel_read" in capabilities on an engine that does this, so a client
 *                         tells "handle_id on cancel is understood" from an engine that reads the path alone.
 *
 *   handle_status request: {"verb":"hydration.handle_status","handle_id":"h1"}
 *               reply:    {"ok":true,"state":"done","completed":{<the completed event line as the subscribe stream sent it>}}
 *                         {"ok":true,"state":"unknown"}   no outcome recorded: the transfer may still run, the daemon restarted,
 *                                                         or the outcome is older than ten minutes (gkrost/unidrive-cli#437)
 *                         errs: missing_handle_id
 *
 *   Upload progress: while a client-written file uploads, the stream carries
 *   {"event":"uploading","path":"...","handle_id":"...","bytes_done":N,"bytes_total":M}
 *   coalesced to a few per second per file, correlated by the open_write
 *   handle like `completed`.
 *   Download progress (gkrost/unidrive-cli#23): while a download runs, every open_read and hydrate waiting for it gets
 *   {"event":"downloading","path":"...","handle_id":"...","bytes_done":N,"bytes_total":M} about twice a second
 *   (handle_id absent for hydrate; bytes_total 0 when unknown).
 *                            handle_id is OPTIONAL: present → registers a JVM open-set entry (O_TRUNC live open);
 *                            absent → no registration (one-shot setattr/bare-truncate, backward-compatible).
 *
 *   subscribe   request:  {"verb":"hydration.subscribe"[,"since_seq":N,"run_id":"<run>"]}
 *   subscribe   reply:    {"ok":true,"tail_seq":T,"run_id":"<run>"[,"replay":"complete"|"gap"]} — and from then on, the
 *                         connection becomes a one-way event stream (server-pushed NDJSON of HydrationEvent serializations,
 *                         each with "seq" after its event name). With since_seq the stream starts with the kept events after
 *                         it (gkrost/unidrive-cli#437: the last REPLAY_CAPACITY, progress not kept); "gap" says some are gone.
 *                         errs: invalid_since_seq, missing_run_id
 *
 * Subscribe pipeline: each subscribed connection gets its own bounded queue
 * (capacity 64). The single fan-out site (dispatchEvent) deals events to all
 * subscribers; per-subscriber writer coroutines drain their queue and push
 * NDJSON lines via the writer function. When a subscriber's queue is full the
 * dispatcher drops the OLDEST queued event that is not an outcome (never a
 * `completed`, nor a `failed` that is not retried) and bumps a per-subscriber
 * lost counter; outcomes are kept beyond 64; the writer emits one `{"event":"lost","since_last":N}` sentinel
 * line ahead of the next deliverable event and resets the counter. A subscriber is DISCONNECTED (gkrost/unidrive-cli#845, owner
 * decision 2026-11-26) when it stops reading while the replay ring (REPLAY_CAPACITY events; a download is three) fills past what it was
 * last given, or when its queue holds more than SUBSCRIBER_TERMINAL_HARD_CAP outcomes (a memory bound): its writer stops, its queue is
 * dropped and its connection is closed with no final line. It subscribes again with since_seq and run_id, and the ring (not its
 * queue) supplies what it missed, or `replay:"gap"` when the ring has moved past it. The whole
 * registry plus writer-coroutine teardown is owned by this handler;
 * onSubscriberDisconnect(connectionId) is the production hook called from
 * IpcServer's connection-close listener.
 */
class HydrationIpcHandler(
    private val hydration: Hydration,
    // The random part of the write-handle ids this daemon run issues; a seam for the contract corpus.
    handleIdRun: String = randomHandleIdRun(),
    // gkrost/unidrive-cli#24: where the first spellings persist across a daemon restart; null = in memory only (tests).
    spellingsStore: NameSpellingStore? = null,
    // gkrost/unidrive-cli#851: the released-hold sweep progress daemon.status reports; null = untracked (tests, a
    // mirror daemon), so a marked delete still answers exactly as before.
    private val deleteSweep: DeleteSweepProgress? = null,
    // gkrost/unidrive-cli#798: the held-delete sweep authorisations (deletes.sweep_begin / _add / _cancel and the
    // sweep_id matching); null = none (tests without a store), so the verbs answer unsupported.
    private val sweeps: DeleteSweepAuthorizations? = null,
    // gkrost/unidrive-cli#798: true under `require_presence = "destructive"`: a marked delete without a `sweep_id` is refused sweep_required.
    private val markedDeleteNeedsSweep: Boolean = false,
    // gkrost/unidrive-cli#437: the clock of the outcome table; a seam for tests.
    private val nowMs: () -> Long = System::currentTimeMillis,
    // gkrost/unidrive-cli#445 item 7: how long an async read's outcome may take to reach the fan-out; a seam for tests.
    asyncDeliveryTimeoutMs: Long = AsyncOpenReads.DELIVERY_TIMEOUT_MS,
) {
    private val outcomes = OutcomeTable(nowMs)

    // Write-handle ids the daemon issues (open_write or create without handle_id): this run's prefix and a counter.
    // No client can name one (see reservedHandleId), so a close from one client never releases another's handle.
    private val issuedHandlePrefix = "$ISSUED_HANDLE_PREFIX$handleIdRun-"
    private val issuedHandles = AtomicLong()

    // open_write ids whose reply has not been returned, keyed by connection and path. The id is registered inside
    // openForWrite before launchSerializedUpload waits for a queue slot, and the reply — the only copy of the id —
    // is sent only after that wait. A retry in that window cannot echo the id (dh- is refused) and must not open
    // a second one. create does not wait on the queue; its reply is formed as soon as the row exists.
    private val unansweredOpenWrite = ConcurrentHashMap<String, String>()

    private fun issueHandleId(): String = issuedHandlePrefix + issuedHandles.incrementAndGet()

    // The run part of the issued handle ids doubles as the id of this daemon run's stream: seq restarts with the daemon.
    private val runId = handleIdRun

    // gkrost/unidrive-cli#437, #845: the numbering, replay ring, subscriber queues and their disconnects (HydrationEventStream.kt).
    private val stream = HydrationEventStream(runId) { event, line ->
        if (event is HydrationEvent.Completed && event.handleId.isNotEmpty()) outcomes.record(event.handleId, line)
    }

    // gkrost/unidrive-cli#445 item 7: the open_reads with "async":true that wait for their outcome (AsyncOpenReads.kt).
    private val asyncReads = AsyncOpenReads(hydration, asyncDeliveryTimeoutMs) { stream.dispatch(it) }

    // Connections that have issued any hydration verb and are still connected — i.e. the
    // FUSE co-daemon serving this profile's view. `handle()` is only ever called for
    // hydration verbs, and the refresh CLI uses sync.subscribe/refresh.run (NOT hydration
    // verbs), so this set never contains a transient CLI connection. Cleared on disconnect.
    private val mountConnections = ConcurrentHashMap.newKeySet<String>()

    /**
     * True when at least one connection has issued `hydration.subscribe`. The Phase-3 mount
     * signal once the co-daemon subscribes on mount; see mount-view-refresh-design.md §6.
     */
    fun hasSubscribers(): Boolean = stream.hasSubscribers()

    /**
     * True when a FUSE co-daemon is currently serving this profile's view (any live connection
     * has issued a hydration verb). The daemon uses this to route `refresh.run` to the one-way
     * enumerate path rather than the legacy sync_root reconcile (mount-view-refresh-design.md §4).
     * Until the co-daemon subscribes on mount (Phase 3), this — not [hasSubscribers] — is the
     * working mount probe; it becomes true once the kernel first accesses the mount.
     */
    fun hasActiveMountConnection(): Boolean = mountConnections.isNotEmpty()

    /** gkrost/unidrive-cli#926 S4: what keeps [connectionId] open while idle: its event subscription or an open handle. */
    fun holdsConnectionState(connectionId: String): Boolean =
        stream.isSubscribed(connectionId) || hydration.holdsHandles(connectionId) || asyncReads.holds(connectionId)

    /**
     * Production wiring entry point. Stores the scope used to launch per-subscriber
     * writer coroutines and the function used to write a single NDJSON line to a
     * given connection. The daemon also registers onSubscriberDisconnect on the
     * IpcServer's connection-close listener so subscribers tear down when their
     * UDS connection drops.
     */
    fun start(scope: CoroutineScope, writer: suspend (connectionId: String, line: String) -> Boolean) {
        nfcWins.scope = scope
        asyncReads.scope = scope
        stream.start(scope, writer)
    }

    /** gkrost/unidrive-cli#845: how the daemon closes a disconnected subscriber's connection; unset, it is only dropped. */
    fun onSubscriberDisconnected(closeConnection: (connectionId: String) -> Unit) = stream.onSubscriberDisconnected(closeConnection)

    /** Fan an event out to every subscriber (the single collector at the caller site drains hydration.events into here). */
    fun dispatchEvent(event: HydrationEvent) {
        if (asyncReads.intercept(event)) return // gkrost/unidrive-cli#445 item 7: one completed per async read, with what it served
        stream.dispatch(event)
        nfcWins.landed(event)
    }

    /**
     * Tear down a subscriber: cancel its writer coroutine, close its queue, drop
     * the registry entry. Idempotent — disconnect for a non-subscribed connection
     * is a no-op (broadcast clients trigger close listeners too, and only some of
     * them are subscribers).
     */
    fun onSubscriberDisconnect(connectionId: String) {
        // Called for EVERY connection close (not only subscribers), so it's also where a
        // mount-client connection drops out of the routing probe. Must run before the
        // not-a-subscriber early return.
        mountConnections.remove(connectionId)
        val prefix = "$connectionId\u0000"
        unansweredOpenWrite.keys.removeIf { it.startsWith(prefix) }
        asyncReads.connectionClosed(connectionId)
        stream.remove(connectionId)
    }

    /**
     * gkrost/unidrive-cli#437: the daemon's reply to this connection's subscribe has been written to the wire (the IpcServer's
     * post-reply hook); a subscriber that holds a replay may start streaming it. No-op for a connection without a
     * subscriber (a refusal never subscribes) and for one whose gate is already open (a plain subscribe, a re-subscribe).
     */
    fun onSubscribeReplyWritten(connectionId: String) = stream.onReplyWritten(connectionId)

    companion object {
        // Per-subscriber bounded queue capacity. Matches the MutableSharedFlow's
        // extraBufferCapacity in HydrationImpl; the SharedFlow is the upstream
        // source and the queue is the per-subscriber smoothing layer.
        const val SUBSCRIBER_QUEUE_CAPACITY = 64

        // gkrost/unidrive-cli#437: how long and how many `completed` outcomes `hydration.handle_status` can answer.
        // The outcome table's own constants; the qualified names stay on the handler for its readers.
        val OUTCOME_TTL_MS: Long get() = OutcomeTable.OUTCOME_TTL_MS
        val OUTCOME_CAP: Int get() = OutcomeTable.OUTCOME_CAP

        // Outcomes one subscriber's queue keeps before it is disconnected (#845): a memory bound; [fellBehindRing] acts first.
        const val SUBSCRIBER_TERMINAL_HARD_CAP = 1024
        const val SUBSCRIBER_REPLAY_HEADROOM = 64 // #845: events of room before the ring evicts what a stalled subscriber still needs

        // gkrost/unidrive-cli#437: how many events (progress not counted, it is never replayed) a `since_seq` subscribe can catch up on.
        const val REPLAY_CAPACITY = 1024

        // The prefix of every write-handle id the daemon issues, then the run's random part and a counter: dh-<12 hex>-<n>.
        const val ISSUED_HANDLE_PREFIX = "dh-"
        private const val INVALID_HANDLE_ID = "invalid_handle_id"
        private const val HANDLE_ID_RUN_BYTES = 6

        private fun randomHandleIdRun(): String =
            java.util.HexFormat.of().formatHex(ByteArray(HANDLE_ID_RUN_BYTES).also { java.security.SecureRandom().nextBytes(it) })

        // Registered on IpcServer at startup; the contract suite checks dispatch coverage.
        val VERBS: List<String> = listOf(
            "hydration.open_read",
            "hydration.open_write",
            "hydration.open_write_begin",
            "hydration.close_read",
            "hydration.close_handle",
            "hydration.hydrate",
            "hydration.dehydrate",
            "hydration.subscribe",
            "hydration.last_synced",
            "hydration.matches_local",
            "hydration.list",
            "hydration.stat",
            LOCATE,
            "hydration.mkdir",
            "hydration.unlink",
            "hydration.rmdir",
            DeleteSweepAuthorizations.BEGIN,
            DeleteSweepAuthorizations.ADD,
            DeleteSweepAuthorizations.CANCEL,
            "hydration.create",
            "hydration.rename",
            "hydration.cancel",
            HANDLE_STATUS,
            REFUSE_NAME,
            VIEW_PAGE,
            PARENT_GONE_RESOLVE,
        )

        /** The outcome of a handle's transfer, from a short-lived table that survives a reconnect (gkrost/unidrive-cli#437); also the daemon.status capability. */
        const val HANDLE_STATUS = "hydration.handle_status"

        /** A file the client does not upload for its twin, recorded and cleared (gkrost/unidrive-cli#24); also the daemon.status capability. */
        const val REFUSE_NAME = "hydration.refuse_name"

        /** gkrost/unidrive-cli#1104: what to do with the uploads refused because their cloud folder is gone; also the daemon.status capability. */
        const val PARENT_GONE_RESOLVE = "uploads.parent_gone.resolve"

        /** One page of a read-only view for a front-end's own list (the Recents list's "more" button). */
        const val VIEW_PAGE = "view.page"

        /** Where the items with the given remote ids are now (gkrost/unidrive-cli#632); also the daemon.status capability. */
        const val LOCATE = "hydration.locate"

        /** gkrost/unidrive-cli#760: the read-only provider verbs the IPC server cancels when their client goes away mid-request. */
        val CANCEL_ON_PEER_GONE_VERBS: List<String> = listOf(LOCATE)

        // The most ids one locate request names; a client's reconciler checks tens to hundreds at a time.
        const val LOCATE_MAX_IDS = 5000

        // A page holds this many references when the request names no limit, and at most the most a provider's route answers.
        private const val VIEW_PAGE_DEFAULT_LIMIT = 50
        private const val VIEW_PAGE_MAX_LIMIT = 1000
    }
    suspend fun handle(connectionId: String, jsonRequest: String): String {
        val request = HydrationRequest.parse(jsonRequest) ?: return reply(ok = false, error = "missing_verb")
        val verb = request.string("verb") ?: return reply(ok = false, error = "missing_verb")
        // Any hydration verb on a connection marks it a live mount client (see mountConnections); a page of a view is
        // what a status UI's list asks for, not a mount.
        if (verb != VIEW_PAGE) mountConnections.add(connectionId)
        return try {
            nfcWins.around(verb, request.string("path")) { dispatch(connectionId, verb, request, jsonRequest) }
        } catch (_: InvalidLogicalPath) {
            reply(ok = false, error = HydrationError.INVALID_PATH_TOKEN)
        }
    }

    private suspend fun dispatch(
        connectionId: String,
        verb: String,
        request: HydrationRequest,
        line: String,
    ): String {
        return when (verb) {
            "hydration.open_read" -> {
                val handleId = request.string("handle_id") ?: return reply(ok = false, error = "missing_handle_id")
                if (reservedHandleId(handleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // gkrost/unidrive-cli#445 item 7, #1407: `async` and `stream` that are not booleans are refused, never read as a synchronous request.
                request.openReadFlagError()?.let { return reply(ok = false, error = it) }
                if (request.bool("async") == true) return asyncReads.start(connectionId, handleId, path, stream = request.bool("stream") == true)
                when (val r = hydration.openForRead(connectionId, handleId, path)) {
                    is OpenResult.Ok -> openOkReply(r)
                    is OpenResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.open_write" -> {
                // handle_id is OPTIONAL: absent, the daemon issues one and answers it (a client that saw
                // `open_write_create_handle_ids` in daemon.status — open_write and create, not open_write_begin);
                // present, it is the client's own name, as before.
                val clientHandleId = request.string("handle_id")
                if (reservedHandleId(clientHandleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val cache = request.string("cache_path") ?: return reply(ok = false, error = "missing_cache_path")
                if (cache.isEmpty()) return reply(ok = false, error = "missing_cache_path")
                // A local path; Hydration accepts it only inside the profile's hydration cache folder.
                val cachePath =
                    try {
                        Paths.get(cache)
                    } catch (_: InvalidPathException) {
                        return reply(ok = false, error = HydrationError.INVALID_PATH_TOKEN)
                    }
                // base_etag is OPTIONAL: absent (or a row with no recorded token) →
                // unconditional upload, byte-identical to the pre-guard contract.
                val baseEtag = request.string("base_etag")
                val (mtimeMillis, mtimeRefusal) = clientSetTimeOf(request)
                mtimeRefusal?.let { return reply(ok = false, error = it) }
                val unansweredKey = "$connectionId\u0000$path"
                if (clientHandleId == null) retryIssuedOpenWriteReply(connectionId, path, cachePath)?.let { return it }
                val handleId = clientHandleId ?: issueHandleId()
                if (clientHandleId == null) unansweredOpenWrite[unansweredKey] = handleId
                try {
                    val r = claimed(rawPath(request, "path"), { it is OpenResult.Failed }) {
                        hydration.openForWrite(connectionId, handleId, path, cachePath, baseEtag, mtimeMillis)
                    } ?: return nfcWins.clashReply(rawPath(request, "path"))
                    when (r) {
                        is OpenResult.Ok -> openOkReply(r, issuedHandleId = handleId.takeIf { clientHandleId == null })
                        is OpenResult.Failed -> reply(ok = false, error = r.error)
                    }
                } finally {
                    if (clientHandleId == null) unansweredOpenWrite.remove(unansweredKey, handleId)
                }
            }
            "hydration.open_write_begin" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // handle_id is OPTIONAL: present → O_TRUNC live open (registers open-set entry);
                // absent → one-shot setattr/bare-truncate (no registration).
                val handleId = request.string("handle_id")
                if (reservedHandleId(handleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val r = claimed(rawPath(request, "path"), { it is OpenResult.Failed }) {
                    hydration.openWriteBegin(connectionId, path, handleId)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    is OpenResult.Ok -> openOkReply(r)
                    is OpenResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.close_read", "hydration.close_handle" -> {
                val handleId = request.string("handle_id") ?: return reply(ok = false, error = "missing_handle_id")
                asyncReads.cancelHandle(connectionId, handleId) // an async read still pending ends cancelled (gkrost/unidrive-cli#445)
                if (verb == "hydration.close_read") hydration.closeReadHandle(connectionId, handleId) else hydration.closeHandle(connectionId, handleId)
                reply(ok = true)
            }
            "hydration.hydrate" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // gkrost/unidrive-cli#23: on behalf of this connection, so that its close ends the wait.
                when (val r = hydration.hydrate(path, connectionId)) {
                    HydrateResult.Ok -> reply(ok = true)
                    is HydrateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.dehydrate" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.dehydrate(path)) {
                    DehydrateResult.Ok -> reply(ok = true)
                    DehydrateResult.Busy -> reply(ok = false, error = "busy")
                    is DehydrateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.last_synced" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.lastSynced(path)) {
                    is LastSyncedResult.Ok -> LastSyncedReply(mtimeMs = r.mtimeEpochMillis).encode()
                    is LastSyncedResult.Unknown -> reply(ok = false, error = r.reason)
                }
            }
            "hydration.matches_local" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val local = request.string("local_path")
                if (local.isNullOrEmpty()) return reply(ok = false, error = "missing_local_path")
                // Whether it is an absolute path of THIS computer is the engine's to say (MountEngine.contentMatchesLocal); a string that is
                // no path at all (a NUL, ...) stops here.
                val localPath =
                    try {
                        Paths.get(local)
                    } catch (_: InvalidPathException) {
                        return reply(ok = false, error = "invalid_local_path")
                    }
                when (val r = hydration.matchesLocal(path, localPath)) {
                    is MatchesLocalResult.Same -> MatchesLocalReply(result = "same", method = r.method).encode()
                    is MatchesLocalResult.Differs -> MatchesLocalReply(result = "differs", method = r.method).encode()
                    is MatchesLocalResult.Unknown -> MatchesLocalReply(result = "unknown", reason = r.reason).encode()
                    is MatchesLocalResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.list" -> listReply(request)
            PARENT_GONE_RESOLVE -> parentGoneResolveReply(request)
            "hydration.stat" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.stat(path)) {
                    is StatResult.Ok -> StatReply(entry = r.entry.toWire()).encode()
                    is StatResult.Unknown -> reply(ok = false, error = r.reason)
                    is StatResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.mkdir" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // gkrost/unidrive-cli#445: "parents":true makes the folders above and answers a folder that is there as existed.
                val parents = request.bool("parents") == true
                val r = claimed(rawPath(request, "path"), { it is MkdirResult.ParentNotFound || it is MkdirResult.Failed || (!parents && it is MkdirResult.Existed) }) {
                    if (parents) hydration.mkdirParents(path) else hydration.mkdir(path)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    MkdirResult.Ok -> MkdirReply().encode()
                    MkdirResult.Existed -> if (parents) MkdirReply(existed = true).encode() else reply(ok = false, error = "path_exists")
                    MkdirResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    is MkdirResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.unlink" -> unlinkVerb(request)
            "hydration.rmdir" -> rmdirVerb(request)
            "hydration.create" -> {
                // handle_id is OPTIONAL like open_write's: absent, the reply carries the id the daemon issued.
                val clientHandleId = request.string("handle_id")
                if (reservedHandleId(clientHandleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val handleId = clientHandleId ?: issueHandleId()
                val r = claimed(
                    rawPath(request, "path"),
                    { it is CreateResult.ParentNotFound || it is CreateResult.PathExists || it is CreateResult.Failed },
                    makesParents = request.bool("create_parents") == true,
                ) {
                    if (request.bool("create_parents") == true) hydration.createCreatingParents(connectionId, handleId, path) else hydration.create(connectionId, handleId, path)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    is CreateResult.Ok -> r.toWire().encode()
                    CreateResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    CreateResult.PathExists -> reply(ok = false, error = "path_exists")
                    is CreateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            LOCATE -> locateReply(request)
            DeleteSweepAuthorizations.BEGIN -> sweeps?.beginVerb(line) ?: reply(ok = false, error = "unsupported")
            DeleteSweepAuthorizations.ADD -> sweeps?.addVerb(line) ?: reply(ok = false, error = "unsupported")
            DeleteSweepAuthorizations.CANCEL -> sweeps?.cancelVerb(line) ?: reply(ok = false, error = "unsupported")
            REFUSE_NAME -> {
                // Not guarded by name_clash: two spellings of one name are exactly what this verb reports.
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                if (request.bool("clear") == true) {
                    return ClearedReply(cleared = hydration.clearNameRefusal(path)).encode()
                }
                when (val r = hydration.refuseName(path, request.string("sibling")?.takeIf { it.isNotEmpty() })) {
                    RefuseNameResult.Ok -> reply(ok = true)
                    RefuseNameResult.InCloud -> reply(ok = false, error = "path_exists")
                    RefuseNameResult.PathIsFolder -> reply(ok = false, error = "path_is_folder")
                    RefuseNameResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    is RefuseNameResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.rename" -> {
                val oldPath = pluckPath(request, "old_path") ?: return reply(ok = false, error = "missing_old_path")
                val newPath = pluckPath(request, "new_path") ?: return reply(ok = false, error = "missing_new_path")
                // replace is OPTIONAL (default false): POSIX overwrite-if-exists.
                val replace = request.bool("replace") ?: false
                // The old path's spelling is only checked: a rename records nothing for it. The new path's is claimed
                // before the verb, like every verb that records a spelling.
                nameClash(rawPath(request, "old_path"))?.let { return it }
                // Every non-Ok answer is a failure for the claim's ownership: OldPathNotFound,
                // NewParentNotFound and NewPathExists are their own variants, not RenameResult.Failed
                // members, and a rename that refused them must not leave the destination spelling claimed.
                val r = claimed(rawPath(request, "new_path"), { it !is RenameResult.Ok }, makesParents = request.bool("create_parents") == true) {
                    if (request.bool("create_parents") == true) hydration.renameCreatingParents(oldPath, newPath, replace) else hydration.rename(oldPath, newPath, replace)
                } ?: return nfcWins.clashReply(rawPath(request, "new_path"))
                when (r) {
                    is RenameResult.Ok -> {
                        spellings.forget(rawPath(request, "old_path"))
                        reply(ok = true)
                    }
                    RenameResult.OldPathNotFound -> reply(ok = false, error = "old_path_not_found")
                    RenameResult.NewParentNotFound -> reply(ok = false, error = "new_parent_not_found")
                    RenameResult.NewPathExists -> reply(ok = false, error = "new_path_exists")
                    is RenameResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.cancel" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // Idempotent: cancelled=true when a queued/running upload or a wait for a download was
                // aborted, false when nothing was in flight — both satisfy the
                // caller's "nothing more happens" goal, so both are ok.
                // gkrost/unidrive-cli#23: with handle_id, only the open_read of that handle stops waiting (uploads untouched).
                val handleId = request.string("handle_id")
                val async = asyncReads.cancel(path, handleId) // gkrost/unidrive-cli#445 item 7: also before the read waits for a download
                val cancelled =
                    if (handleId != null) {
                        hydration.cancelDownload(path, handleId)
                    } else {
                        val upload = hydration.cancelUpload(path)
                        hydration.cancelDownload(path) || upload
                    }
                CancelledReply(cancelled = cancelled || async).encode()
            }
            HANDLE_STATUS -> {
                val handleId = request.string("handle_id")
                if (handleId.isNullOrEmpty()) return reply(ok = false, error = "missing_handle_id")
                val line = outcomes.lookup(handleId)
                if (line == null) {
                    // Nothing recorded: still running, never seen by this daemon run, or aged out. The client keeps its own backstop.
                    HandleStatusReply(state = "unknown").encode()
                } else {
                    HandleStatusReply(state = "done", completed = Json.parseToJsonElement(line)).encode()
                }
            }
            "hydration.subscribe" -> {
                // gkrost/unidrive-cli#437: since_seq (with the run_id it was read in) asks for the events after it first.
                val sinceSeq = request.wholeNumber("since_seq")
                if (request.has("since_seq") && sinceSeq == null) return reply(ok = false, error = "invalid_since_seq")
                val clientRunId = request.string("run_id")
                if (sinceSeq != null && clientRunId.isNullOrEmpty()) return reply(ok = false, error = "missing_run_id")
                stream.subscribe(connectionId, sinceSeq, clientRunId)
            }
            VIEW_PAGE -> viewPage(request)
            else -> reply(ok = false, error = "unknown_verb")
        }
    }

    // The reply a retry of an issued-id open_write answers without running the verb again: the id is still unanswered
    // on this connection and the open got past its refusals, so the path is pinned under it. Null: the verb must run
    // (nothing issued here yet, or the open never registered).
    private fun retryIssuedOpenWriteReply(connectionId: String, path: String, cachePath: Path): String? {
        val pending = unansweredOpenWrite["$connectionId\u0000$path"] ?: return null
        // Registered means openForWrite got past its refusals and the path is pinned under this id.
        // Before that, a retry must run the verb, not be told an id for an open that did not happen.
        if (!hydration.hasRegisteredWriteHandle(connectionId, pending, path)) return null
        return openOkReply(OpenResult.Ok(cachePath), issuedHandleId = pending)
    }

    // gkrost/unidrive-cli#1104: {folder, action: "recreate" | "keep_local"}. Removing the local copies is the client's (its mass-delete guard).
    private suspend fun parentGoneResolveReply(request: HydrationRequest): String {
        val folder = request.string("folder")?.takeIf { it.isNotEmpty() } ?: return reply(ok = false, error = "missing_folder")
        val action = ParentGoneAction.fromWire(request.string("action")) ?: return reply(ok = false, error = "invalid_action")
        val impl = hydration as? HydrationImpl ?: return reply(ok = false, error = "unsupported")
        return when (val r = ParentGoneResolver(impl).resolve(folder, action)) {
            is ParentGoneResolution.Offered -> ParentGoneResolvedReply(folder = folder, action = action.wire, offered = r.rows).encode()
            is ParentGoneResolution.Acknowledged -> ParentGoneResolvedReply(folder = folder, action = action.wire, acknowledged = r.rows).encode()
            ParentGoneResolution.FolderUnknown -> reply(ok = false, error = "folder_unknown")
            ParentGoneResolution.NotParentGone -> reply(ok = false, error = "not_parent_gone")
            is ParentGoneResolution.CreateFailed -> ErrorReply(error = "create_failed", message = UrlRedaction.redact(r.reason)).encode()
        }
    }

    // The typed render boundary: a HydrationError becomes its ErrorReply through [HydrationError.toWire] —
    // a bare token stays bare, a parameterised one keeps "<token>: <payload>", and Generic answers
    // provider_error with its redacted text in `message` (contract level 31, error.tokens:v1).
    private fun reply(ok: Boolean, error: HydrationError): String =
        if (ok) OkReply().encode() else error.toWire().encode()

    // The literal tokens (`missing_path`, `busy`, ...): every failure call site passes one; a null with
    // ok = false is a bug and fails loudly instead of answering a token the registry does not know.
    private fun reply(ok: Boolean, error: String? = null): String =
        if (ok) OkReply().encode() else ErrorReply(error = UrlRedaction.redact(checkNotNull(error))).encode()

    // gkrost/unidrive-cli#717: `reason` and `child` ride on the not_empty refusal where the refusal knows them, so a
    // client can tell a child it never saw (never retry the delete) from a provider that still lists just-trashed
    // children (retry is right), and can name the child. daemon.status promises them with "hydration.rmdir_not_empty_reason".
    private fun notEmptyReply(r: RmdirResult.NotEmpty): String = NotEmptyReply(reason = r.reason, child = r.child).encode()

    private fun openOkReply(r: OpenResult.Ok, issuedHandleId: String? = null): String = r.toWire(issuedHandleId).encode()

    // A client-named handle id with the prefix of the ids the daemon issues: refused, so no client can hold one.
    private fun reservedHandleId(handleId: String?): Boolean = handleId != null && handleId.startsWith(ISSUED_HANDLE_PREFIX)

    // Reads a LOGICAL co-daemon path field and canonicalises it to NFC. This is the
    // single point where co-daemon paths enter the JVM; normalizing once here makes
    // every downstream op (cache resolution + provider delete/createFolder/move + the
    // StateDatabase NFC lookups) see the same NFC form as the NFC-stored data. The
    // co-daemon may send a decomposed (NFD) name (macOS-origin accents) for a row
    // stored composed (NFC) — without this an NFD deleteRemote 404s on the NFC cloud
    // object and an NFD cache lookup misses the NFC-named file. Mirrors the existing
    // ingestion-chokepoint approach. Runs on the JSON-DECODED value, so an escaped
    // decomposed form (o + escaped combining diaeresis) is normalized too. NOT applied to
    // `cache_path` (a local filesystem path, not a logical one) or `prefix`
    // (StateDatabase.listDirectChildren already normalizes it). Every value is then
    // validated (requireLogicalPath): this is the one place every verb's logical path
    // passes through.
    private fun pluckPath(request: HydrationRequest, key: String): String? =
        request.string(key)?.let { requireLogicalPath(PathNormalizer.nfc(it)) }

    // gkrost/unidrive-cli#24: the path field as the client spelled it, before the NFC canonicalisation; see [NameSpellings].
    private val spellings = NameSpellings(spellingsStore)
    private val nfcWins = NfcSpellingWins(spellings, hydration)

    private fun rawPath(request: HydrationRequest, key: String): String = request.string(key).orEmpty()

    // The delete verbs (gkrost/unidrive-cli#798): the sweep check runs before anything is claimed or deleted.
    private suspend fun unlinkVerb(request: HydrationRequest): String {
        val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
        // archive#1178: "permanent":true deletes for good (rm --permanent); the provider must be able to.
        val permanent = request.bool("permanent") == true
        val sweep = sweepAuth(DeleteSweepAuthorizations.OP_UNLINK, path, request, recursive = false, discardLocal = false, permanent)
        if (sweep is DeleteSweepAuth.Refused) return reply(ok = false, error = sweep.token)
        if (sweep is DeleteSweepAuth.SpentAlready) return SpentReply().encode()
        // gkrost/unidrive-cli#851: the mark is declared before the delete runs, so a failed first op stays owed.
        val sweepTotal = sweepMark(request, request.string("sweep_id"))
        nameClash(rawPath(request, "path"))?.let { return refused(sweep, "name_clash", it) }
        return when (val r = countedOffOnThrow(sweep) { hydration.unlink(path, permanent) }) {
            is UnlinkResult.Ok -> deleteOk(rawPath(request, "path"), sweepTotal, sweep)
            UnlinkResult.PathIsFolder -> refused(sweep, "path_is_folder")
            UnlinkResult.Busy -> refused(sweep, "busy")
            is UnlinkResult.Failed -> failed(sweep, r.error)
        }
    }

    private suspend fun rmdirVerb(request: HydrationRequest): String {
        val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
        // archive#1035: plain rmdir is strict; "recursive":true is the client meaning the whole tree.
        val recursive = request.bool("recursive") == true
        val permanent = request.bool("permanent") == true
        val sweep = sweepAuth(DeleteSweepAuthorizations.OP_RMDIR, path, request, recursive, request.bool("discard_local") == true, permanent)
        if (sweep is DeleteSweepAuth.Refused) return reply(ok = false, error = sweep.token)
        if (sweep is DeleteSweepAuth.SpentAlready) return SpentReply().encode()
        // gkrost/unidrive-cli#851: one rmdir, recursive or not, is one item of the sweep, like the client counts it.
        val sweepTotal = sweepMark(request, request.string("sweep_id"))
        nameClash(rawPath(request, "path"))?.let { return refused(sweep, "name_clash", it) }
        val discard = recursive && request.bool("discard_local") == true
        return when (val r = countedOffOnThrow(sweep) { if (discard) hydration.rmdirDiscardingLocal(path, permanent) else hydration.rmdir(path, recursive, permanent) }) {
            is RmdirResult.Ok -> deleteOk(rawPath(request, "path"), sweepTotal, sweep)
            RmdirResult.PathIsFile -> refused(sweep, "path_is_file")
            is RmdirResult.NotEmpty -> refused(sweep, "not_empty", notEmptyReply(r))
            RmdirResult.Busy -> refused(sweep, "busy")
            is RmdirResult.Failed -> failed(sweep, r.error)
        }
    }

    // gkrost/unidrive-cli#851: the ok reply of a marked delete counts one item off the sweep; the first spelling is
    // forgotten like before. One helper for unlink and rmdir, whose ok branches are otherwise identical.
    // gkrost/unidrive-cli#798: a delete under a sweep_id counts through the sweep record instead: its item was spent
    // in authoriseDelete BEFORE the delete ran, so ok marks it landed and restarts the quiet clock; a null item is no sweep, counts nothing.
    private fun deleteOk(raw: String, sweepTotal: Int, sweep: DeleteSweepAuth?): String {
        spellings.forget(raw)
        val sweepItem = (sweep as? DeleteSweepAuth.Approved)?.item
        when {
            sweepItem != null -> sweeps?.confirmDelete(sweepItem)
            sweepTotal > 0 -> deleteSweep?.completed(sweepTotal)
        }
        return reply(ok = true)
    }

    // gkrost/unidrive-cli#1330 review: a delete that throws or is cancelled (its client went away) has the unknown outcome
    // of a provider failure: its spent item is counted off the bar, as Failed is, and the throw goes on.
    @Suppress("TooGenericExceptionCaught") // deliberate: any throw, cancellation included, counts off and goes on
    private inline fun <T> countedOffOnThrow(sweep: DeleteSweepAuth, delete: () -> T): T =
        try {
            delete()
        } catch (e: Exception) {
            sweeps?.failed(sweep)
            throw e
        }

    // gkrost/unidrive-cli#1330: a refusal whose delete did not complete gives its sweep item back
    // (DeleteSweepAuthorizations.refused); a provider failure (Failed) does not come here, its item stays spent.
    private fun refused(sweep: DeleteSweepAuth, token: String, refusal: String = reply(ok = false, error = token)): String = sweeps?.refused(sweep, token, refusal) ?: refusal

    // gkrost/unidrive-cli#1330: a failed delete's item stays spent; the released-hold bar counts it off (DeleteSweepAuthorizations.failed).
    private fun failed(sweep: DeleteSweepAuth, error: HydrationError): String = reply(ok = false, error = error).also { sweeps?.failed(sweep) }

    // gkrost/unidrive-cli#798: the sweep authorisation of a delete; with no store only the destructive mark rule applies.
    private fun sweepAuth(op: String, path: String, request: HydrationRequest, recursive: Boolean, discardLocal: Boolean, permanent: Boolean): DeleteSweepAuth {
        val sweepId = request.string("sweep_id")
        val marked = (request.count("sweep_total", 0, 1..DeleteSweepProgress.SWEEP_TOTAL_MAX) ?: 0) > 0
        return sweeps?.authoriseDelete(DeleteSweepAuthorizations.DeleteFacts(op, path, recursive, discardLocal, permanent), sweepId, marked, markedDeleteNeedsSweep)
            ?: if (markedDeleteNeedsSweep && marked && sweepId == null) DeleteSweepAuth.Refused(DeleteSweepAuthorizations.SWEEP_REQUIRED) else DeleteSweepAuth.Approved(null)
    }

    // gkrost/unidrive-cli#851: the request's sweep_total, 0 when it marks nothing. The mark declares the sweep (or keeps
    // it, or starts the next one) in [DeleteSweepProgress.declared] before the verb runs; the ok reply completes the
    // same total, so a delete of an earlier sweep that lands late does not count against the next one. A request that
    // carries a sweep_id (gkrost/unidrive-cli#798) ignores the mark: the sweep record owns the progress.
    private fun sweepMark(request: HydrationRequest, sweepId: String?): Int {
        val total = request.count("sweep_total", 0, 1..DeleteSweepProgress.SWEEP_TOTAL_MAX) ?: 0
        if (total > 0 && sweepId == null) deleteSweep?.declared(total)
        return total
    }

    // The name_clash answer for a verb that names a name by another spelling than the one a client used for it first.
    private fun nameClash(vararg raws: String): String? = raws.firstOrNull { spellings.clashes(it) }?.let { nfcWins.clashReply(it) }

    // gkrost/unidrive-cli#452: the name_clash guard around a verb that records a spelling. The claim — a putIfAbsent
    // per name that could have a twin ([NameSpellings.claim]) — is the check and the reservation in one step, so a
    // twin-spelled verb on another connection clashes instead of racing past a read-only check. The claim is
    // persisted when the verb succeeded ([NameSpellings.commit]) and given back when it did not, or when the verb
    // threw (a cancelled caller included), so a failed verb leaves no spelling behind. Null: the claim clashed, and
    // the verb did not run.
    //
    // gkrost/unidrive-cli#445: a verb that [makesParents] may fail after it made some of the folders above the path; those
    // folders stay, so their spellings stay claimed: the folders that were not there before the verb and are there after it
    // are committed, the rest of the claim is given back.
    private suspend fun <R> claimed(
        rawPath: String,
        failed: (R) -> Boolean,
        makesParents: Boolean = false,
        verb: suspend () -> R,
    ): R? {
        val claim = spellings.claim(rawPath) ?: return null
        val leaf = PathNormalizer.nfc(rawPath.trimEnd('/'))
        val absent = if (makesParents) claim.map { it.first }.filter { it != leaf && !folderRowAt(it) }.toSet() else emptySet()
        try {
            val r = verb()
            if (failed(r)) {
                val made = claim.filter { it.first in absent && folderRowAt(it.first) }
                if (made.isNotEmpty()) spellings.commit(made)
                spellings.rollback(claim - made.toSet())
            } else {
                spellings.commit(claim)
            }
            return r
        } catch (e: CancellationException) {
            spellings.rollback(claim)
            throw e
        }
    }

    private suspend fun folderRowAt(nfcPath: String): Boolean = (hydration.stat(nfcPath) as? StatResult.Ok)?.entry?.isFolder == true

    // The validation of a LOGICAL path at the IPC boundary, for every verb that takes one ([isLogicalPath]): a path it
    // refuses throws [InvalidLogicalPath], which [handle] answers with invalid_path before the verb runs.
    private fun requireLogicalPath(path: String): String = if (isLogicalPath(path)) path else throw InvalidLogicalPath()

    // No stack trace: it is a refusal, answered on the wire.
    private class InvalidLogicalPath : RuntimeException(null, null, false, false)

    // hydration.list: the folder's entries, whole or (gkrost/unidrive-cli#445) one page of them in path order (ListPaging).
    private suspend fun listReply(request: HydrationRequest): String {
        // Not NFC-normalised here (StateDatabase.listDirectChildren does that), but validated like every path.
        val prefix = request.string("prefix")?.let { requireLogicalPath(it) } ?: return reply(ok = false, error = "missing_prefix")
        val paging = ListPaging.of(request, prefix)
        if (paging is ListPaging.Refused) return reply(ok = false, error = paging.token)
        val page = paging as? ListPaging.Page
        return when (val r = hydration.list(prefix, page?.window)) {
            is ListResult.Ok -> page?.reply(r) ?: serialiseListEntries(r.entries, r.complete, r.listedAtMs)
            is ListResult.Failed -> reply(ok = false, error = r.error)
        }
    }

    // view.page: one page of a read-only view for a front-end's own list (ipc-write-protocol.md section 4.2).
    private suspend fun viewPage(request: HydrationRequest): String {
        val kind = request.string("kind") ?: return reply(ok = false, error = "missing_kind")
        val offset = request.count("offset", 0, 0..Int.MAX_VALUE) ?: return reply(ok = false, error = "invalid_offset")
        val limit = request.count("limit", VIEW_PAGE_DEFAULT_LIMIT, 1..VIEW_PAGE_MAX_LIMIT)
            ?: return reply(ok = false, error = "invalid_limit")
        return when (val r = hydration.viewPage(kind, offset, limit)) {
            is ViewPageResult.Ok -> r.toWire().encode()
            ViewPageResult.UnknownView -> reply(ok = false, error = "unknown_view")
            is ViewPageResult.Failed -> reply(ok = false, error = r.error)
        }
    }

    // hydration.locate: where the items with the given remote ids are now (gkrost/unidrive-cli#632).
    private suspend fun locateReply(request: HydrationRequest): String {
        val ids = request.strings("remote_ids") ?: return reply(ok = false, error = "missing_remote_ids")
        if (ids.size > LOCATE_MAX_IDS) return reply(ok = false, error = "too_many_ids")
        return when (val r = hydration.locate(ids)) {
            is LocateResult.Ok -> LocateReply(items = r.items.map { it.toWire() }).encode()
            is LocateResult.Failed -> reply(ok = false, error = r.error)
        }
    }
}
