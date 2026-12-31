package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashEmptyOutcome
import org.krost.unidrive.TrashItem
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.TrashChangedReply
import org.krost.unidrive.ipc.TrashEmptyReply

/**
 * The `trash.empty` verb (docs/dev/specs/presence-destructive-verbs-design.md section 3.2): empties the provider's own trash
 * for good, what `trash purge --remote --all` does, served by the daemon's live provider and its unlocked credentials, so a
 * caller needs no CLI process of its own. ADMIN class and in [org.krost.unidrive.sync.IpcAuth.PRESENCE_DESTRUCTIVE_VERBS]:
 * under `require_presence = "destructive"` or `"admin"` the gate refuses it before this handler runs unless the request
 * carries a presence proof, which binds both expected values when sent; under `"off"` it runs on the full-scope token alone.
 *
 * - The request may carry `expected_count` and `expected_bytes` (whole numbers >= 0): the items the caller saw and their
 *   [fileBytes]. The daemon lists first and refuses with `trash_changed` and the current values when one differs. That
 *   narrows the race, it does not close it: an item trashed between the listing and the provider call goes too.
 * - The reply is `{"ok":true,"result":"emptied"|"queued","count":N}`, the words of `trash purge --remote --all --json`:
 *   `count` is the number of items at listing time, `queued` a provider that only enqueued the deletion
 *   ([TrashEmptyOutcome.Queued]; Internxt above 10,000 items). An empty trash answers `emptied` with count 0.
 * - Refusals: `unsupported` (the provider declares no [Capability.RemoteTrash]; checked first, and `daemon.status` then does
 *   not list the capability; or its SPI answers [CapabilityResult.Unsupported]), `invalid_expected_count`,
 *   `invalid_expected_bytes`, `trash_changed`, `provider_error` with the redacted message.
 * - Selected items are `trash.purge` ([TrashPurgeRpcHandler]). On Internxt the whole-trash empty deletes only the rows still
 *   in the trash; a selective purge deletes by uuid, so that provider lists the trash again right before each delete.
 * - After a completed empty the daemon runs [afterEmpty] off the reply (the quota refresh).
 */
class TrashEmptyRpcHandler(
    private val provider: CloudProvider,
    private val afterEmpty: suspend () -> Unit = {},
    private val launcher: CoroutineScope? = null,
    private val io: CoroutineDispatcher = Dispatchers.IO,
) {
    // The listing and the empty are the provider's own code: whatever they throw is provider_error with the redacted
    // message, so the daemon keeps serving (cancellation is rethrown first).
    @Suppress("TooGenericExceptionCaught", "ReturnCount")
    suspend fun handle(jsonRequest: String): String {
        if (Capability.RemoteTrash !in provider.capabilities()) return refusal(IpcErrorTokens.Unsupported)
        val request = jsonRequest.asJsonObjectOrNull()
        val expectedCount =
            request?.get("expected_count")?.takeIf { it !is JsonNull }?.let {
                wholeNumber(it)?.takeIf { n -> n <= Int.MAX_VALUE } ?: return refusal(IpcErrorTokens.InvalidExpectedCount)
            }
        val expectedBytes =
            request?.get("expected_bytes")?.takeIf { it !is JsonNull }?.let {
                wholeNumber(it) ?: return refusal(IpcErrorTokens.InvalidExpectedBytes)
            }
        val (items, outcome) =
            try {
                withContext<Pair<List<TrashItem>, CapabilityResult<TrashEmptyOutcome>?>>(io) {
                    val listed = provider.listTrash() as? CapabilityResult.Success ?: return@withContext emptyList<TrashItem>() to UNSUPPORTED
                    val items = listed.value
                    val changed =
                        (expectedCount != null && items.size.toLong() != expectedCount) ||
                            (expectedBytes != null && fileBytes(items) != expectedBytes)
                    items to if (changed) null else provider.emptyTrash()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
                return ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode()
            }
        if (outcome == null) return TrashChangedReply(count = items.size, fileBytes = expectedBytes?.let { fileBytes(items) }).encode()
        if (outcome !is CapabilityResult.Success) return refusal(IpcErrorTokens.Unsupported)
        if (outcome.value == TrashEmptyOutcome.Completed) {
            if (launcher != null) launcher.launch { afterEmpty() } else afterEmpty()
        }
        val result = if (outcome.value == TrashEmptyOutcome.Queued) "queued" else "emptied"
        return TrashEmptyReply(result = result, count = items.size).encode()
    }

    companion object {
        /** The verb, and the `daemon.status` capability that says the daemon's provider can serve it. */
        const val VERB = "trash.empty"

        private val UNSUPPORTED = CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider does not expose its trash")

        private fun wholeNumber(element: JsonElement): Long? =
            (element as? JsonPrimitive)?.takeIf { !it.isString }?.content?.toLongOrNull()?.takeIf { it >= 0 }

        private fun refusal(token: IpcErrorTokens) = ErrorReply(error = token.token).encode()
    }
}
