package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashEmptyOutcome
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
 * carries a presence proof, which binds `expected_count` when sent; under `"off"` it runs on the full-scope token alone.
 *
 * - The request may carry `expected_count` (a whole number >= 0): the number of items the caller saw. The daemon lists the
 *   trash first and refuses with `trash_changed` (and the `count` it holds now) when the count differs; nothing is deleted.
 *   It narrows the race between what the user approved and what goes, it does not close it: an item trashed between the
 *   listing and the provider call goes too.
 * - The reply is `{"ok":true,"result":"emptied"|"queued","count":N}`, the words of `trash purge --remote --all --json`:
 *   `count` is the number of items at listing time, `queued` a provider that only enqueued the deletion
 *   ([TrashEmptyOutcome.Queued]; Internxt above 10,000 items). An empty trash answers `emptied` with count 0.
 * - Refusals: `unsupported` (the provider declares no [Capability.RemoteTrash]; checked first, and `daemon.status` then does
 *   not list the capability; or its SPI answers [CapabilityResult.Unsupported]), `invalid_expected_count`,
 *   `trash_changed`, `provider_error` with the redacted message.
 * - Selected items are `trash.purge` ([TrashPurgeRpcHandler]). On Internxt the whole-trash empty deletes only the rows still
 *   in the trash; a selective purge deletes by uuid, so that provider lists the trash again right before each delete.
 * - After a completed empty the daemon runs [afterEmpty] off the reply (the quota refresh, so the next `daemon.status`
 *   shows the freed space).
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
        val expected = jsonRequest.asJsonObjectOrNull()?.get("expected_count")?.takeIf { it !is JsonNull }
        val expectedCount =
            expected?.let {
                (it as? JsonPrimitive)?.takeIf { p -> !p.isString }?.content?.toIntOrNull()?.takeIf { n -> n >= 0 }
                    ?: return refusal(IpcErrorTokens.InvalidExpectedCount)
            }
        val (count, outcome) =
            try {
                withContext<Pair<Int, CapabilityResult<TrashEmptyOutcome>?>>(io) {
                    val listed = provider.listTrash() as? CapabilityResult.Success ?: return@withContext 0 to UNSUPPORTED
                    val count = listed.value.size
                    if (expectedCount != null && count != expectedCount) return@withContext count to null
                    count to provider.emptyTrash()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
                return ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode()
            }
        if (outcome == null) return TrashChangedReply(count = count).encode()
        if (outcome !is CapabilityResult.Success) return refusal(IpcErrorTokens.Unsupported)
        if (outcome.value == TrashEmptyOutcome.Completed) {
            if (launcher != null) launcher.launch { afterEmpty() } else afterEmpty()
        }
        val result = if (outcome.value == TrashEmptyOutcome.Queued) "queued" else "emptied"
        return TrashEmptyReply(result = result, count = count).encode()
    }

    companion object {
        /** The verb, and the `daemon.status` capability that says the daemon's provider can serve it. */
        const val VERB = "trash.empty"

        private val UNSUPPORTED = CapabilityResult.Unsupported(Capability.RemoteTrash, "Provider does not expose its trash")

        private fun refusal(token: IpcErrorTokens) = ErrorReply(error = token.token).encode()
    }
}
