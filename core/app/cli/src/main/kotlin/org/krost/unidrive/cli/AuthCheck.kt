package org.krost.unidrive.cli

import java.util.concurrent.Callable
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.NotSignedInException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.auth.CredentialLockedException
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.http.Priority
import org.krost.unidrive.io.ndjsonLine
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.SignedInReply
import org.krost.unidrive.ipc.toJsonObject
import org.slf4j.LoggerFactory
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand

internal const val AUTH_CHECK_DEFAULT_TIMEOUT_SECONDS: Long = 20
internal const val AUTH_CHECK_MAX_TIMEOUT_SECONDS: Long = 300

private const val DAEMON_ANSWER_GRACE_MS = 5_000L

private val NETWORK_STATUSES = setOf(408, 502, 503, 504, 524)

/** Maps a credential-check exception to a [LifecycleError] without quoting raw response text. */
internal fun checkFailure(e: Throwable): LifecycleError =
    when {
        e is NotSignedInException -> LifecycleError("not_signed_in", "no sign-in is stored for this profile; sign in first", e)
        e is AuthenticationException ->
            LifecycleError("credentials_rejected", "the provider did not accept the stored sign-in (revoked, expired or another account)", e)
        e is UnsupportedOperationException -> LifecycleError("unsupported", "this provider has no credential check", e)
        e is CredentialLockedException -> LifecycleError("credential_sealed", e.message ?: "unlock the vault and retry", e)
        e is CredentialProtectionException -> LifecycleError("credential_protection_unavailable", e.message ?: "the credential protection is unavailable", e)
        else ->
            unreachableRefusal(e, "asked")
                ?: (e as? ProviderException)?.let(::providerAnswerFailure)
                ?: LifecycleError("provider_error", "the check failed: ${e.javaClass.simpleName}", e)
    }

private fun providerAnswerFailure(e: ProviderException): LifecycleError {
    val status = e.httpStatus
    return if (status == null || status in NETWORK_STATUSES) {
        LifecycleError("network_error", "the provider could not be asked: ${e.javaClass.simpleName}${status?.let { " (HTTP $it)" } ?: ""}", e)
    } else {
        LifecycleError("provider_error", "the provider answered, but not usably: ${e.javaClass.simpleName} (HTTP $status)", e)
    }
}

// The provider's answer, or null when it gave none within the limit; a failure is its refusal.
@Suppress("TooGenericExceptionCaught")
private suspend fun askProvider(
    provider: CloudProvider,
    timeoutSeconds: Long,
): CredentialProof? =
    try {
        withTimeoutOrNull(timeoutSeconds * 1000) { provider.checkCredentials() }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        throw checkFailure(e)
    }

/**
 * Runs the check of [provider] within [timeoutSeconds] and returns the success reply; every failure is a [LifecycleError]
 * with the token of [checkFailure], and an exceeded limit is `network_error` (the provider could not be asked: not a verdict).
 */
internal suspend fun checkProvider(
    profile: String,
    provider: CloudProvider,
    timeoutSeconds: Long,
): JsonObject {
    val proof =
        askProvider(provider, timeoutSeconds)
            ?: throw LifecycleError("network_error", "the provider did not answer within $timeoutSeconds s")
    // The account is absent, not null, when the provider does not say it.
    return SignedInReply(profile = profile, account = proof.account).toJsonObject()
}

/** The `--timeout` of the command or of the request: 1 to [AUTH_CHECK_MAX_TIMEOUT_SECONDS], else `invalid_timeout`. */
internal fun requireCheckTimeout(seconds: Long): Long {
    if (seconds !in 1..AUTH_CHECK_MAX_TIMEOUT_SECONDS) {
        throw LifecycleError("invalid_timeout", "--timeout must be between 1 and $AUTH_CHECK_MAX_TIMEOUT_SECONDS seconds")
    }
    return seconds
}

@Command(
    name = "check",
    description = [
        "Prove the stored sign-in of a profile against the provider with one authenticated call: no sync, no scan, " +
            "no sign-in prompt. Prints status authenticated (with the account when the provider says it) or a refusal " +
            "token: not_signed_in, credentials_rejected, network_error (could not be asked: not a verdict), provider_error, " +
            "unsupported, credential_sealed (the token is sealed under the vault key: unlock the vault). Exit 1 on any refusal. A running daemon of the profile is asked itself, so its token refresh is not raced.",
    ],
    mixinStandardHelpOptions = true,
)
class AuthCheckCommand : Callable<Int> {
    @ParentCommand
    lateinit var authCmd: AuthCommand

    @Option(names = ["--profile"], description = ["Profile (default: -p, else the default profile)"])
    var profile: String? = null

    @Option(names = ["--json"], description = ["Print the result (or the refusal) as one JSON object on stdout"])
    var json: Boolean = false

    @Option(
        names = ["--timeout"],
        description = ["Seconds to wait for the provider before answering network_error (default: \${DEFAULT-VALUE}, at most 300)"],
    )
    var timeoutSeconds: Long = AUTH_CHECK_DEFAULT_TIMEOUT_SECONDS

    override fun call(): Int =
        reply(json) {
            val limit = requireCheckTimeout(timeoutSeconds)
            val target = resolveProfileTarget(authCmd.parent, profile)
            // No account, nothing to prove: answered before any provider is built.
            if (LifecycleHooks.factoryFor(target.type)?.metadata?.authType.equals("None", ignoreCase = true)) {
                throw LifecycleError("unsupported", "profile '${target.name}' (type ${target.type}) has no account to check")
            }
            withProfileLockOrDaemon(
                target,
                viaDaemon = { endpoint ->
                    val request =
                        buildJsonObject {
                            put("verb", AuthCheckRpcHandler.VERB)
                            put("timeout_seconds", limit)
                        }
                    askDaemonToSignIn(target, endpoint, request, timeoutMs = limit * 1000 + DAEMON_ANSWER_GRACE_MS)
                },
            ) {
                runBlocking(Priority.Foreground) {
                    val provider = LifecycleHooks.providerFor(authCmd.parent, target)
                    try {
                        checkProvider(target.name, provider, limit)
                    } finally {
                        provider.close()
                    }
                }
            }
        }
}

/** RPC handler for `auth.check` (docs/dev/specs/unidrive-daemon-design.md §4.12). */
internal class AuthCheckRpcHandler(
    private val profile: String,
    private val provider: CloudProvider,
) {
    private val log = LoggerFactory.getLogger(AuthCheckRpcHandler::class.java)

    private val oneAtATime = Mutex()

    @Suppress("TooGenericExceptionCaught")
    suspend fun check(jsonRequest: String): String {
        val body = jsonRequest.asJsonObjectOrNull() ?: return ErrorReply(error = "invalid_request", message = NOT_ONE_OBJECT).encode()
        val seconds =
            when (val element = body["timeout_seconds"]) {
                null, JsonNull -> AUTH_CHECK_DEFAULT_TIMEOUT_SECONDS
                else -> element.strictLongOrNull() ?: return ErrorReply(error = "invalid_timeout", message = "timeout_seconds must be a whole number of seconds").encode()
            }
        return oneAtATime.withLock {
            try {
                ndjsonLine(checkProvider(profile, provider, requireCheckTimeout(seconds)).toString())
            } catch (e: LifecycleError) {
                log.info("{}: refused ({})", VERB, e.token)
                refusalOf(e)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("{}: the check failed: {}", VERB, e.javaClass.simpleName)
                ErrorReply(error = "provider_error", message = "the check failed: ${e.javaClass.simpleName}").encode()
            }
        }
    }

    companion object {
        const val VERB: String = "auth.check"
    }
}
