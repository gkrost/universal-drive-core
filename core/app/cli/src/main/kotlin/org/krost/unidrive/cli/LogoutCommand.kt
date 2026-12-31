package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.AccountName
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.UnprovenAccountId
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.TokenRevocation
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.localfs.LocalFsProviderFactory
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.StateDatabase
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.http.Priority

@Command(
    name = "logout",
    description = [
        "Sign out: remove the stored credentials and, where the provider has a revoke call (Dropbox), revoke its token; " +
            "for the other providers only the local credentials go, and the output says so. The sync state is kept unless " +
            "--delete-state is given (the state and the failed-upload record exist only on this machine). " +
            "Works while the profile's daemon runs: the sign-out is handed to the daemon over IPC, which refuses " +
            "while uploads are pending (without credentials they cannot finish) and keeps running unauthenticated.",
    ],
    mixinStandardHelpOptions = true,
)
class LogoutCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: Main

    @Option(names = ["--profile"], description = ["Profile (default: -p, else the default profile)"])
    var profile: String? = null

    // Deleting state is opt-in; --keep-state is accepted for compatibility and is the default.
    @Option(names = ["--keep-state"], description = ["Keep the sync state (the default; accepted for compatibility)"])
    var keepState: Boolean = false

    @Option(
        names = ["--delete-state"],
        description = ["Delete state.db, scan-staging.db, failures.jsonl and the stored user and name of the state (account_id, account_name); refused while the profile's daemon runs"],
    )
    var deleteState: Boolean = false

    @Option(
        names = ["--force-pending"],
        description = ["Sign out even though uploads are still pending (refusal token uploads_pending; failed uploads alone do not block)"],
    )
    var forcePending: Boolean = false

    @Option(names = ["--json"], description = ["Print the result (or the refusal) as one JSON object on stdout"])
    var json: Boolean = false

    override fun call(): Int {
        // --keep-state wins over --delete-state.
        val delete = deleteState && !keepState
        if (json) {
            // Last resort: still one JSON refusal, with the exception type only (a message could quote a response).
            @Suppress("TooGenericExceptionCaught")
            return try {
                emitJson(logout(parent, profile, delete, forcePending).json)
                0
            } catch (e: LifecycleError) {
                emitJson(lifecycleErrorJson(e))
                e.exitCode
            } catch (e: CredentialProtectionException) {
                emitJson(
                    lifecycleErrorJson(
                        LifecycleError("credential_protection_unavailable", e.message ?: "unlock the native credential store and retry", e),
                    ),
                )
                1
            } catch (e: Exception) {
                emitJson(lifecycleErrorJson(LifecycleError("internal_error", "unexpected failure: ${e.javaClass.simpleName}")))
                1
            }
        }

        val configPath = parent.configBaseDir().resolve("config.toml")
        if (!Files.exists(configPath)) parent.reportConfigMissingAndExit(configPath)
        return try {
            val target = resolveProfileTarget(parent, profile)
            val result = logout(parent, profile, delete, forcePending)
            println("Logged out of ${profileLabel(target)}.")
            for (f in result.removedFiles) println("  Removed: $f")
            result.revocation?.let { println("  ${it.consoleLine()}") }
            if (!delete) println("  Sync state preserved.")
            if (result.viaDaemon) println("  The daemon keeps running without credentials (unauthenticated).")
            0
        } catch (e: LifecycleError) {
            System.err.println("Error: ${e.message}")
            1
        } catch (e: CredentialProtectionException) {
            System.err.println("Error: ${e.message ?: "the credential marker could not be removed from the OS secret store"}")
            1
        }
    }
}

/** The provider's name, with the profile in brackets when it differs from the type. */
internal fun profileLabel(target: ProfileTarget): String {
    val displayName = ProviderRegistry.getMetadata(target.type)?.displayName ?: target.type
    return if (target.name != target.type) "$displayName (${target.name})" else displayName
}

/** [revoked]: true only when the provider confirmed, false when it did not, null when not asked. */
internal enum class Revocation(
    val revoked: Boolean?,
    val token: String,
) {
    REVOKED(true, "revoked"),

    /** The token may still work. */
    FAILED(false, "failed"),

    /** No revoke call exists; only the local credentials went. */
    UNSUPPORTED(null, "unsupported"),

    /** Already signed out. */
    NOT_AUTHENTICATED(null, "not_signed_in"),
    ;

    fun revokedJson(): JsonElement = revoked?.let { JsonPrimitive(it) } ?: JsonNull

    fun consoleLine(): String =
        when (this) {
            REVOKED -> "The provider confirmed that the token was revoked."
            FAILED -> "The provider could not be asked to revoke the token; it may still work. Revoke it in the provider's account settings."
            UNSUPPORTED -> "Local credentials removed; the provider session was not revoked (the provider has no revoke call)."
            NOT_AUTHENTICATED -> "There was no valid sign-in to revoke."
        }
}

/** A failure is [Revocation.FAILED]; the local sign-out goes on either way. */
@Suppress("TooGenericExceptionCaught")
internal suspend fun revokeToken(provider: CloudProvider): Revocation =
    try {
        when (provider.revokeToken()) {
            TokenRevocation.REVOKED -> Revocation.REVOKED
            TokenRevocation.UNSUPPORTED -> Revocation.UNSUPPORTED
        }
    } catch (_: AuthenticationException) {
        Revocation.NOT_AUTHENTICATED
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        Revocation.FAILED
    }

/**
 * Revocation first (it needs the token), then local forgetting. A [CredentialProtectionException] passes
 * through: the marker must survive while its secret-store item cannot be removed.
 */
@Suppress("TooGenericExceptionCaught")
internal suspend fun signOutProvider(provider: CloudProvider): Revocation {
    val revocation = revokeToken(provider)
    try {
        provider.logout()
    } catch (e: CredentialProtectionException) {
        throw e
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        // The caller's file deletion is the local sign-out.
    }
    return revocation
}

internal fun deleteCredentialFiles(profileDir: Path): List<String> =
    StoragePermissions.SIGN_OUT_FILES.mapNotNull { name ->
        val file = profileDir.resolve(name)
        if (Files.deleteIfExists(file)) file.toString() else null
    }

internal fun deleteStateFiles(profileDir: Path): List<String> =
    STATE_FILES.mapNotNull { name ->
        val file = profileDir.resolve(name)
        // Staging before state.db, so a failure there does not go on to delete state.db.
        if (Files.deleteIfExists(file)) file.toString() else null
    }

// Staging names first, then state.db (a checkpoint left behind is resumed). Root-seen marker and side files
// are state too. AccountOwner and AccountName describe the state's drive: they go with the state, never with
// the credentials, so a later sign-in is still compared with them.
internal val STATE_FILES =
    StateDatabase.stagingFileNames() +
        listOf("state.db", "failures.jsonl", LocalFsProviderFactory.ROOT_SEEN_MARKER) +
        StateDatabase.sidecarNames() +
        AccountOwner.FILE_NAME +
        AccountOwner.NO_ID_FILE_NAME +
        AccountName.FILE_NAME +
        UnprovenAccountId.FILE_NAME

@Suppress("TooGenericExceptionCaught")
internal fun logoutAndDeleteLocalFiles(
    profileDir: Path,
    keepState: Boolean,
    logout: suspend () -> Unit,
): List<String> {
    try {
        runBlocking(Priority.Foreground) { logout() }
    } catch (e: CredentialProtectionException) {
        throw e
    } catch (_: Exception) {
        // the files below are the local sign-out
    }
    val deleted = deleteCredentialFiles(profileDir).toMutableList()
    if (!keepState) deleted += deleteStateFiles(profileDir)
    return deleted
}

/** [json] is the `--json` reply, the rest the console rendering. */
internal class LogoutResult(
    val json: JsonObject,
    /** Empty when the daemon did the deletion. */
    val removedFiles: List<String>,
    /** A running daemon signed out over IPC. */
    val viaDaemon: Boolean,
    /** null when an old daemon answered. */
    val revocation: Revocation? = null,
)

/** Test seams. */
internal object LogoutHooks {
    /** Also where the sign-in steps find a daemon ([withProfileLockOrDaemon]). */
    var socketPath: (String) -> Path = { IpcServer.defaultSocketPath(it) }

    /** Sends `auth.logout`; null when the daemon could not be asked. */
    var requestLogout: (IpcEndpoint, Boolean) -> JsonObject? = { endpoint, force -> sendAuthLogout(endpoint, force) }
}

/**
 * Signs [profileOption] (else `-p`, else the default) out. A running daemon does it over IPC and keeps its
 * state (`--delete-state` refused); a stopped profile is signed out here under the lock, with the same refusals
 * as `profile remove`. Never exits the JVM.
 */
internal fun logout(
    main: Main,
    profileOption: String?,
    deleteState: Boolean,
    forcePending: Boolean,
): LogoutResult {
    val target = resolveProfileTarget(main, profileOption)
    val socket = LogoutHooks.socketPath(target.name)
    when (ProfileRemover.holderOf(target.profileDir, socket)) {
        ProfileRemover.Holder.OTHER ->
            throw LifecycleError("profile_in_use", "profile '${target.name}' is in use by another Universal Drive process; stop it first")

        // null: the daemon stopped meanwhile; the local form takes over.
        ProfileRemover.Holder.DAEMON -> askRunningDaemon(target, socket, deleteState, forcePending)?.let { return it }

        ProfileRemover.Holder.NONE -> {}
    }
    return withProfileLock(target) { logoutStoppedProfile(main, target, deleteState, forcePending) }
}

/** A daemon that does not answer but holds the profile is `daemon_running`; null when it went away. */
private fun askRunningDaemon(
    target: ProfileTarget,
    socket: Path,
    deleteState: Boolean,
    forcePending: Boolean,
): LogoutResult? {
    if (deleteState) {
        throw LifecycleError(
            "daemon_running",
            "the sync state of the running daemon of profile '${target.name}' cannot be deleted; " +
                "stop it first (`unidrive -p ${target.name} daemon stop`), then run logout --delete-state",
        )
    }
    val reply = LogoutHooks.requestLogout(IpcEndpoint(socket, target.profileDir, target.name), forcePending)
    if (reply != null) return signedOutByDaemon(target, reply)
    if (ProfileRemover.holderOf(target.profileDir, socket) != ProfileRemover.Holder.NONE) {
        throw LifecycleError(
            "daemon_running",
            "the daemon of profile '${target.name}' did not answer the sign-out; " +
                "stop it first (`unidrive -p ${target.name} daemon stop`)",
        )
    }
    return null
}

private fun signedOutByDaemon(
    target: ProfileTarget,
    reply: JsonObject,
): LogoutResult {
    if ((reply["ok"] as? JsonPrimitive)?.content == "true") {
        val token = (reply["revocation"] as? JsonPrimitive)?.takeIf { it.isString }?.content
        val json =
            buildJsonObject {
                put("ok", true)
                put("profile", target.name)
                put("credentials_removed", reply.optBoolean("credentials_removed") ?: false)
                put("revoked", reply.optBoolean("revoked")?.let { JsonPrimitive(it) } ?: JsonNull)
                // An older daemon's `revoked` only meant "logout() returned".
                if (token != null) put("revocation", token)
                put("state_kept", true)
                put("daemon_unauthenticated", true)
            }
        return LogoutResult(json, emptyList(), viaDaemon = true, revocation = Revocation.entries.firstOrNull { it.token == token })
    }
    throw daemonRefusal(target, reply)
}

/** Unknown tokens pass through. */
private fun daemonRefusal(
    target: ProfileTarget,
    reply: JsonObject,
): LifecycleError =
    when (val token = (reply["error"] as? JsonPrimitive)?.takeIf { it.isString }?.content) {
        "uploads_pending" -> {
            val pending = (reply["pending"] as? JsonPrimitive)?.content?.toIntOrNull() ?: 0
            val failed = (reply["failed"] as? JsonPrimitive)?.content?.toIntOrNull() ?: 0
            LifecycleError(
                "uploads_pending",
                "profile '${target.name}' still has uploads that never reached the cloud ($pending pending, $failed of them failed); " +
                    "let them finish, or run again with --force-pending",
                details =
                    buildJsonObject {
                        put("pending", pending)
                        put("failed", failed)
                        (reply["paths"] as? JsonArray)?.let { put("paths", it) }
                    },
            )
        }
        "credential_protection_unavailable" ->
            LifecycleError(
                token,
                "the credential marker of profile '${target.name}' could not be removed from the OS secret store; unlock it and retry",
            )
        "presence_required", "presence_invalid", "presence_expired" -> presenceRefusal(target.name, token, reply)
        // A daemon below level 35 that started locked answers unknown_verb (read as too old below).
        "vault_locked" -> LifecycleError(token, lockedDaemonMessage(target.name))
        "unknown_verb" ->
            LifecycleError(
                "daemon_running",
                "the running daemon of profile '${target.name}' is older than this command and cannot sign out over IPC; " +
                    "stop it first (`unidrive -p ${target.name} daemon stop`)",
            )
        else ->
            LifecycleError(
                token ?: "daemon_logout_failed",
                "the daemon of profile '${target.name}' refused the sign-out${token?.let { " ($it)" } ?: ""}",
            )
    }

/** Under the profile lock. */
private fun logoutStoppedProfile(
    main: Main,
    target: ProfileTarget,
    delete: Boolean,
    forcePending: Boolean,
): LogoutResult {
    if (!forcePending) ProfileRemover.refuseIfUploadsPending(target.profileDir, target.name)
    val revoked: Revocation =
        when (val provider = providerToSignOut(main, target)) {
            null -> Revocation.UNSUPPORTED
            else ->
                try {
                    runBlocking(Priority.Foreground) { signOutProvider(provider) }
                } finally {
                    runCatching { provider.close() }
                }
        }
    val removedCredentials = deleteCredentialFiles(target.profileDir)
    val removed = removedCredentials.toMutableList()
    var stateKept = true
    if (delete) {
        removed += deleteStateFiles(target.profileDir)
        stateKept = false
    }
    logSignOut(
        target.profileDir,
        SignOutFacts("logout", target.name, stateKept, credentialsRemoved = removedCredentials.isNotEmpty(), forcePending = forcePending, via = "cli"),
    )
    val json =
        buildJsonObject {
            put("ok", true)
            put("profile", target.name)
            put("credentials_removed", removedCredentials.isNotEmpty())
            put("revoked", revoked.revokedJson())
            put("revocation", revoked.token)
            put("state_kept", stateKept)
            put("daemon_unauthenticated", false)
        }
    return LogoutResult(json, removed, viaDaemon = false, revocation = revoked)
}

/**
 * null when there is no token to revoke: a provider without an account (localfs) that refuses to build when its
 * root is gone. Any other provider's refusal passes through.
 */
private fun providerToSignOut(
    main: Main,
    target: ProfileTarget,
): CloudProvider? =
    try {
        main.createProviderForName(target.name)
    } catch (e: ProviderException) {
        if (ProviderRegistry.getMetadata(target.type)?.authType != "None") throw e
        null
    }

/** null when the daemon cannot be asked (no socket, no full scope, no reply in time); never a refusal. */
internal fun sendAuthLogout(
    endpoint: IpcEndpoint,
    force: Boolean,
    // Long enough for the daemon's revocation round trip: giving up early reads as unanswered although it went through.
    timeoutMs: Long = 30_000,
): JsonObject? =
    sendDaemonRequest(
        endpoint,
        if (force) """{"verb":"auth.logout","force":true}""" else """{"verb":"auth.logout"}""",
        timeoutMs,
    )

/**
 * One [request] on a full-scope connection; null when unanswered. Throws only for a missing presence proof
 * (nothing sent). The request may carry a secret: never printed or logged.
 */
internal fun sendDaemonRequest(
    endpoint: IpcEndpoint,
    request: String,
    timeoutMs: Long,
): JsonObject? {
    if (!Files.exists(endpoint.socketPath)) return null
    return try {
        (ipcRequest(endpoint, IpcAuth.Scope.FULL, request, timeoutMs) as? IpcReply.Line)?.text?.asJsonObjectOrNull()
    } catch (e: LifecycleError) {
        // A presence refusal must reach the caller, not trigger direct credential cleanup.
        throw e
    } catch (_: Exception) {
        null
    }
}

/** The CLI signs what its own config guards, so a refusal means the daemon runs a policy the config no longer names. */
internal fun presenceRefusal(
    profile: String,
    token: String,
    reply: JsonObject,
): LifecycleError {
    val verb = (reply["verb"] as? JsonPrimitive)?.takeIf { it.isString }?.content ?: "this step"
    return LifecycleError(
        token,
        "the daemon of profile '$profile' needs a presence proof for $verb ([general] require_presence) that this command did not send; " +
            "if require_presence changed since the daemon started, restart it (`unidrive -p $profile daemon stop`), or run the command on the stopped profile",
    )
}

private fun JsonObject.optBoolean(key: String): Boolean? =
    (this[key] as? JsonPrimitive)?.takeIf { !it.isString }?.content?.toBooleanStrictOrNull()

private val signOutLog = org.slf4j.LoggerFactory.getLogger("org.krost.unidrive.cli.SignOut")

/**
 * The caller as the handshake declared it. The name is not a verified identity: any full-token holder can send
 * any name. For the log line only.
 */
internal class SignOutCaller(val client: String?, val scope: String?, val connection: String?)

/** [caller] is null without a connection. */
internal class SignOutFacts(
    val verb: String,
    val profile: String,
    val stateKept: Boolean,
    val credentialsRemoved: Boolean,
    val forcePending: Boolean,
    val via: String,
    val caller: SignOutCaller? = null,
)

/** The one INFO line of a sign-out; what is kept is read from [profileDir], not assumed. No secrets. */
internal fun logSignOut(
    profileDir: Path,
    facts: SignOutFacts,
) {
    val nameKept = Files.exists(profileDir.resolve(AccountName.FILE_NAME))
    signOutLog.info(
        "sign-out: verb={} profile={} state_kept={} account_name_kept={} via={} force_pending={} credentials_removed={} client={} scope={} conn={}",
        facts.verb,
        facts.profile,
        facts.stateKept,
        nameKept,
        facts.via,
        facts.forcePending,
        facts.credentialsRemoved,
        facts.caller?.client ?: NO_CALLER,
        facts.caller?.scope ?: NO_CALLER,
        facts.caller?.connection ?: NO_CALLER,
    )
}

private const val NO_CALLER = "none"
