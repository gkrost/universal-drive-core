package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.HistoryListReply
import org.krost.unidrive.ipc.HistoryLostEvent
import org.krost.unidrive.ipc.HistoryOrderWire
import org.krost.unidrive.ipc.HistoryRetryAcceptedReply
import org.krost.unidrive.ipc.HistoryRowWire
import org.krost.unidrive.ipc.HistorySubscribedReply
import org.krost.unidrive.ipc.HistoryUnavailableReply
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.ipc.RequestRefusalReply
import org.krost.unidrive.ipc.toJsonObject
import org.krost.unidrive.ipc.HistoryRowEvent
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.telemetry.HistoryCursor
import org.krost.unidrive.telemetry.HistoryOrderCursor
import org.krost.unidrive.telemetry.HistoryReader
import org.krost.unidrive.telemetry.RetryOutcomeRecord
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.telemetry.TransferResult
import org.krost.unidrive.telemetry.TransferRow
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.HistoryRetryOutcome
import org.slf4j.LoggerFactory
import java.sql.SQLException
import java.util.concurrent.ConcurrentHashMap

/** Seam between `history.retry` and the mount layer. */
interface HistoryRetryEngine {
    fun retryUpload(
        path: String,
        payloadOperationId: String,
        requestId: String,
    ): HistoryRetryOutcome
}

/** Returns the mount layer's retry engine, or null when no mount is served. */
fun mountHistoryRetryEngine(hydration: HydrationImpl?): HistoryRetryEngine? =
    hydration?.let { h ->
        object : HistoryRetryEngine {
            override fun retryUpload(path: String, payloadOperationId: String, requestId: String): HistoryRetryOutcome =
                h.retryUpload(path, payloadOperationId, requestId)
        }
    }

/**
 * RPC handlers for `history.*` verbs (docs/dev/specs/unidrive-daemon-design.md §4.8).
 * Reads run on [readDispatcher] against a dedicated read-only connection so neither the writer
 * nor the IPC event loop blocks. Missing history or read failures answer `history_unavailable`,
 * never an empty list.
 */
@Suppress("TooManyFunctions")
internal class HistoryRpcHandler(
    private val history: TransferHistory?,
    private val unavailableReason: String,
    private val readDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val subscriberCapacity: Int = SUBSCRIBER_QUEUE_CAPACITY,
    private val retry: HistoryRetryEngine? = null,
    private val clock: () -> Long = System::currentTimeMillis,
) : AutoCloseable {
    private class Tail(
        val seq: Long,
        val row: TransferRow,
    )

    private class Subscriber(
        val queue: Channel<Tail>,
    ) {
        @Volatile var job: Job? = null

        // Single-writer coroutine tracks last emitted seq to detect dropped tail snapshots.
        @Volatile var lastSeq: Long = 0
    }

    private val subscribers = ConcurrentHashMap<String, Subscriber>()
    private var scope: CoroutineScope? = null
    private var writer: (suspend (connectionId: String, line: String) -> Boolean)? = null
    private var reader: HistoryReader? = null
    private val dispatchTail: (Long, TransferRow) -> Unit = ::dispatch

    fun start(
        scope: CoroutineScope,
        write: suspend (connectionId: String, line: String) -> Boolean,
    ) {
        this.scope = scope
        this.writer = write
        history?.addTailListener(dispatchTail)
    }

    fun register(
        server: IpcServer,
        scope: CoroutineScope,
    ) {
        start(scope, server::writeToConnection)
        server.registerHandler("history.list") { _, json -> list(json) }
        server.registerHandler("history.subscribe") { connId, _ ->
            val reply = subscribe(connId)
            // Send reply before starting the stream so the subscriber's first line is the reply.
            if (isOkReplyLine(reply)) server.scheduleAfterReply(connId) { beginStreaming(connId) }
            reply
        }
        server.registerHandler("history.retry") { _, json -> retry(json) }
        server.registerHandler("history.report") { _, json -> report(json) }
        server.registerConnectionCloseListener { connId -> onConnectionClosed(connId) }
        if (history != null) server.registerIdleExemptVerbs(listOf("history.subscribe"))
        server.registerIdleHold { subscribers.containsKey(it) }
    }

    suspend fun list(jsonRequest: String): String {
        val h = history ?: return unavailable(unavailableReason)
        val request =
            when (val parsed = HistoryListRequest.parse(jsonRequest)) {
                is HistoryListRequest.Refused -> return error(parsed.token)
                is HistoryListRequest.Ok -> parsed
            }
        return withContext(readDispatcher) {
            try {
                // Capture before querying so every snapshot up to tailSeq is visible in the query.
                val tailSeq = h.tailSeq
                val r = readerFor(h)
                val page = r.query(request.query)
                val incomplete = h.stats.incomplete || r.incompleteSince() != null
                val rows = ArrayList<HistoryRowWire>()
                var bytes = 0
                var included = 0
                for (row in page.rows) {
                    val json = rowWire(row)
                    bytes += IpcWire.encode(HistoryRowWire.serializer(), json).length
                    // Always include the first row so a page is never empty due to the byte cap.
                    if (included > 0 && bytes > MAX_REPLY_BYTES) break
                    rows += json
                    included++
                }
                val more = page.hasMore || included < page.rows.size
                val applied = request.requestedOrder
                val last = page.rows.getOrNull(included - 1)
                val nextCursor =
                    if (more && last != null) {
                        if (applied != null && !applied.isDefault) {
                            HistoryOrderCursor
                                .of(last, applied, HistoryOrderCursor.filterHash(request.query.directions, request.query.results, request.query.pathPrefix, request.query.fromMs, request.query.toMs, request.query.superseded))
                                .encode()
                        } else {
                            HistoryCursor.of(last).encode()
                        }
                    } else {
                        null
                    }
                HistoryListReply(
                    rows = rows,
                    order = applied?.let { HistoryOrderWire(it.field.wire, it.direction.wire) },
                    liveKeyset = applied?.let { !it.isDefault },
                    nextCursor = nextCursor,
                    tailSeq = tailSeq,
                    incomplete = incomplete,
                ).encode()
            } catch (e: SQLException) {
                log.warn("history.list: reading history.db failed ({}: {})", e.javaClass.simpleName, e.message)
                dropReader()
                unavailable(READ_FAILED)
            }
        }
    }

    suspend fun retry(jsonRequest: String): String {
        val h = history ?: return error(RETRY_UNAVAILABLE)
        val parsed = HistoryRetryRequest.parse(jsonRequest)
        if (parsed is HistoryRetryRequest.Refused) return error(parsed.token)
        parsed as HistoryRetryRequest.Ok
        return withContext(readDispatcher) {
            try {
                // Replay stored outcome first; the referenced row may already be pruned.
                h.retryOutcome(parsed.requestId)?.let { stored ->
                    if (stored.payloadOperationId != parsed.operationId) return@withContext retryRefused(parsed.requestId, "idempotency_conflict")
                    return@withContext retryReplyOf(stored, parsed.requestId)
                }
                val r = readerFor(h)
                val row = r.row(parsed.operationId) ?: return@withContext retryRefused(parsed.requestId, "not_found")
                if (row.direction != TransferDirection.UPLOAD || (row.result != TransferResult.FAILED && row.result != TransferResult.INTERRUPTED)) {
                    return@withContext retryRefused(parsed.requestId, "not_retryable")
                }
                if (r.hasLaterRow(row.path, row.finishedAt ?: row.queuedAt, row.operationId)) {
                    return@withContext retryRefused(parsed.requestId, "not_retryable")
                }
                when (val engine = retry?.retryUpload(row.path, row.operationId, parsed.requestId)) {
                    null -> retryRefused(parsed.requestId, RETRY_UNAVAILABLE)
                    is HistoryRetryOutcome.Refused -> retryRefused(parsed.requestId, engine.token)
                    is HistoryRetryOutcome.Admitted -> HistoryRetryAcceptedReply(operationId = engine.newOperationId, requestId = parsed.requestId).encode()
                }
            } catch (e: SQLException) {
                log.warn("history.retry: reading history.db failed ({}: {})", e.javaClass.simpleName, e.message)
                dropReader()
                unavailable(READ_FAILED)
            }
        }
    }

    suspend fun report(jsonRequest: String): String {
        val h = history ?: return unavailable(unavailableReason)
        return withContext(readDispatcher) {
            try {
                HistoryReportVerb.answer(h, clock(), jsonRequest)
            } catch (e: SQLException) {
                log.warn("history.report: reading history.db failed ({}: {})", e.javaClass.simpleName, e.message)
                dropReader()
                unavailable(READ_FAILED)
            }
        }
    }

    private fun retryRefused(
        requestId: String,
        token: String,
    ): String = RequestRefusalReply(error = token, requestId = requestId).encode()

    private fun retryReplyOf(
        stored: RetryOutcomeRecord,
        requestId: String,
    ): String =
        if (stored.accepted) {
            HistoryRetryAcceptedReply(operationId = stored.newOperationId ?: "", requestId = requestId).encode()
        } else {
            retryRefused(requestId, stored.errorToken ?: "not_retryable")
        }

    fun subscribe(connectionId: String): String {
        val h = history ?: return unavailable(unavailableReason)
        if (scope == null || writer == null) return unavailable(NOT_STARTED)
        subscribers.remove(connectionId)?.let { tearDown(it) }
        val sub = Subscriber(Channel(capacity = subscriberCapacity))
        subscribers[connectionId] = sub
        // Read after registration so subsequent commits are queued without gaps.
        val tailSeq = h.tailSeq
        sub.lastSeq = tailSeq
        return HistorySubscribedReply(tailSeq = tailSeq).encode()
    }

    fun beginStreaming(connectionId: String) {
        val sub = subscribers[connectionId] ?: return
        val scope = scope ?: return
        val write = writer ?: return
        sub.job =
            scope.launch {
                try {
                    for (tail in sub.queue) {
                        // Compute dropped count from seq jump rather than a writer counter to keep marker ordering exact.
                        val lost = tail.seq - sub.lastSeq - 1
                        sub.lastSeq = maxOf(sub.lastSeq, tail.seq)
                        if (lost > 0 && !write(connectionId, lostLine(lost.toInt()))) break
                        if (!write(connectionId, rowLine(tail))) break
                    }
                } finally {
                    subscribers.remove(connectionId, sub)
                    sub.queue.close()
                }
            }
    }

    fun onConnectionClosed(connectionId: String) {
        subscribers.remove(connectionId)?.let { tearDown(it) }
    }

    fun hasSubscribers(): Boolean = subscribers.isNotEmpty()

    override fun close() {
        history?.removeTailListener(dispatchTail)
        subscribers.values.forEach { tearDown(it) }
        subscribers.clear()
        dropReader()
    }

    private fun dispatch(
        seq: Long,
        row: TransferRow,
    ) {
        val tail = Tail(seq, row)
        for (sub in subscribers.values) {
            while (true) {
                val sent = sub.queue.trySend(tail)
                if (sent.isSuccess || sent.isClosed) break
                sub.queue.tryReceive()
            }
        }
    }

    private fun tearDown(sub: Subscriber) {
        sub.job?.cancel()
        sub.queue.close()
    }

    @Synchronized
    private fun readerFor(h: TransferHistory): HistoryReader = reader ?: h.openReader().also { reader = it }

    @Synchronized
    private fun dropReader() {
        reader?.let { runCatching { it.close() } }
        reader = null
    }

    private fun unavailable(reason: String): String = HistoryUnavailableReply(reason = reason).encode()

    private fun error(token: String): String = ErrorReply(error = token).encode()

    companion object {
        private val log = LoggerFactory.getLogger(HistoryRpcHandler::class.java)

        const val SUBSCRIBER_QUEUE_CAPACITY = 256
        const val MAX_REPLY_BYTES = 512 * 1024
        const val MIRROR = "mirror"
        const val OPEN_FAILED = "open_failed"
        private const val READ_FAILED = "read_failed"
        private const val NOT_STARTED = "not_started"
        const val RETRY_UNAVAILABLE = "retry_unavailable"

        fun rowWire(row: TransferRow): HistoryRowWire =
            HistoryRowWire(
                operationId = row.operationId,
                direction = row.direction.wire,
                path = row.path,
                queuedAtMs = row.queuedAt,
                startedAtMs = row.startedAt,
                finishedAtMs = row.finishedAt,
                queueWaitMs = row.queueWaitMs,
                transferMs = row.transferMs,
                bytesTotal = row.bytesTotal,
                bytesDone = row.bytesDone,
                result = row.result.wire,
                errorClass = row.errorClass,
                errorMessage = row.errorMessage,
                attempts = row.attempts,
                maxAttempts = row.maxAttempts,
                nextTryAtMs = row.nextTryAtMs,
                // Populated only on host-reported rows.
                source = row.source,
                operation = row.operation,
                count = row.reportCount,
                spaceReason = row.spaceReason,
                firstPaths = row.reportFirstPaths,
            )

        private fun rowLine(tail: Tail): String = HistoryRowEvent(seq = tail.seq, row = rowWire(tail.row).toJsonObject()).encode()

        private fun lostLine(count: Int): String = HistoryLostEvent(sinceLast = count.toLong()).encode()
    }
}
