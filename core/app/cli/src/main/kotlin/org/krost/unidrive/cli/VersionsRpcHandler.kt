package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.RemoteVersion
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.VersionEntry
import org.krost.unidrive.ipc.VersionsListReply
import org.krost.unidrive.ipc.VersionsRestoredReply
import org.krost.unidrive.sync.PathNormalizer

// versions.list and versions.restore: docs/dev/specs/unidrive-daemon-design.md section 4.20.
class VersionsRpcHandler(
    private val provider: CloudProvider,
    private val afterRestore: suspend (path: String?) -> Unit = {},
    private val launcher: CoroutineScope? = null,
    private val io: CoroutineDispatcher = Dispatchers.IO,
) {
    suspend fun list(jsonRequest: String): String {
        val target = target(jsonRequest) ?: return targetRefusal(jsonRequest)
        return guarded { provider.listVersions(target.path, target.id) }.fold { versions ->
            VersionsListReply(versions = versions.map(::entry)).encode()
        }
    }

    suspend fun restore(jsonRequest: String): String {
        val target = target(jsonRequest) ?: return targetRefusal(jsonRequest)
        val versionId = text(jsonRequest.asJsonObjectOrNull(), "version_id") ?: return refusal(IpcErrorTokens.MissingId)
        return guarded { provider.restoreVersion(target.path, versionId, target.id) }.fold { outcome ->
            when (outcome) {
                is VersionRestoreOutcome.Restored -> {
                    if (launcher != null) launcher.launch { afterRestore(outcome.path) } else afterRestore(outcome.path)
                    VersionsRestoredReply(path = outcome.path).encode()
                }
                VersionRestoreOutcome.NotAVersion -> refusal(IpcErrorTokens.NotAVersion)
                VersionRestoreOutcome.AlreadyCurrent -> refusal(IpcErrorTokens.AlreadyCurrent)
            }
        }
    }

    private class Target(
        val path: String,
        val id: String?,
    )

    private sealed interface Guarded<out T> {
        class Value<T>(
            val value: T,
        ) : Guarded<T>

        class Refused(
            val reply: String,
        ) : Guarded<Nothing>
    }

    private inline fun <T> Guarded<T>.fold(onValue: (T) -> String): String =
        when (this) {
            is Guarded.Value -> onValue(value)
            is Guarded.Refused -> reply
        }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun <T> guarded(call: suspend () -> CapabilityResult<T>): Guarded<T> {
        if (Capability.RemoteVersions !in provider.capabilities()) return Guarded.Refused(refusal(IpcErrorTokens.Unsupported))
        return try {
            when (val result = withContext(io) { call() }) {
                is CapabilityResult.Success -> Guarded.Value(result.value)
                is CapabilityResult.Unsupported -> Guarded.Refused(refusal(IpcErrorTokens.Unsupported))
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: RemoteItemNotFoundException) {
            Guarded.Refused(refusal(IpcErrorTokens.NotFound))
        } catch (e: Exception) {
            val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
            Guarded.Refused(ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode())
        }
    }

    private fun target(jsonRequest: String): Target? {
        val body = jsonRequest.asJsonObjectOrNull()
        val raw = text(body, "path")?.trimEnd('/') ?: return null
        if (!raw.startsWith('/') || raw.split('/').drop(1).any { it in BAD_SEGMENTS }) return null
        return Target(PathNormalizer.nfc(raw), text(body, "id"))
    }

    private fun targetRefusal(jsonRequest: String): String {
        if (Capability.RemoteVersions !in provider.capabilities()) return refusal(IpcErrorTokens.Unsupported)
        val present = text(jsonRequest.asJsonObjectOrNull(), "path") != null
        return refusal(if (present) IpcErrorTokens.InvalidPath else IpcErrorTokens.MissingPath)
    }

    companion object {
        const val LIST = "versions.list"
        const val RESTORE = "versions.restore"

        private val BAD_SEGMENTS = setOf("", ".", "..")

        private fun refusal(token: IpcErrorTokens) = ErrorReply(error = token.token).encode()

        private fun text(
            body: JsonObject?,
            key: String,
        ): String? = (body?.get(key) as? JsonPrimitive)?.takeIf { it.isString }?.content?.takeIf { it.isNotEmpty() }

        private fun entry(v: RemoteVersion) =
            VersionEntry(
                id = v.id,
                current = v.current,
                modifiedMs = v.modified?.toEpochMilli(),
                sizeBytes = v.size,
                author = v.author,
                archivedMs = v.archived?.toEpochMilli(),
            )
    }
}
