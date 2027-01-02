package org.krost.unidrive.cli

import org.krost.unidrive.io.childProcessBuilder
import org.krost.unidrive.io.ndjsonString
import org.krost.unidrive.sync.isValidProfileName
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64

/**
 * Client for the unlock helper protocol (docs/dev/specs/unlock-helper-protocol.md): one JSON object
 * per run over stdin/stdout. Started via [childProcessBuilder] so passphrase env vars never leak.
 */
internal object UnlockHelper {
    const val TIMEOUT_MS: Long = 60_000L

    /** Origin token for a daemon resolving the vault passphrase at startup. */
    const val ORIGIN_DAEMON_START = "daemon_start"

    internal val ORIGINS = setOf(ORIGIN_DAEMON_START)

    /** Soft helper error codes that let the passphrase chain continue to the next source. */
    internal val SOFT_CODES = setOf("declined", "unavailable", "locked_out")

    internal sealed class Result {
        data class Secret(val chars: CharArray) : Result()

        data class Soft(val code: String) : Result()

        data class Hard(val code: String) : Result()
    }

    internal data class RequestContext(
        val profile: String? = null,
        val origin: String? = null,
    )

    /** Builds the unlock request JSON line; omits invalid profile names and unknown origins. */
    internal fun requestLine(
        secretKind: String,
        keyring: Path,
        context: RequestContext? = null,
    ): String =
        buildString {
            append("""{"op":"unlock","secret":${ndjsonString(secretKind)},"keyring":${ndjsonString(keyring.toString())}""")
            context?.profile?.takeIf { isValidProfileName(it) }?.let { append(""","profile":${ndjsonString(it)}""") }
            context?.origin?.takeIf { it in ORIGINS }?.let { append(""","origin":${ndjsonString(it)}""") }
            append("}")
        }

    /** What a `sign` run came back with: the raw signature bytes, or the code the guarded command is refused with. */
    internal sealed class SignResult {
        class Signed(val signature: ByteArray) : SignResult()

        data class Refused(val code: String) : SignResult()
    }

    /**
     * Asks [helperPath] to sign [message] after its presence prompt. Every failure, soft codes included, is
     * [SignResult.Refused]: there is no passphrase chain to fall through to, so a guarded command is refused with the code.
     */
    fun sign(
        helperPath: Path,
        keyring: Path,
        message: ByteArray,
    ): SignResult {
        val process =
            try {
                helperProcessBuilder(helperPath).start()
            } catch (_: Exception) {
                return SignResult.Refused("spawn_failed")
            }
        return try {
            process.outputStream.use { out ->
                val line = """{"op":"sign","keyring":${ndjsonString(keyring.toString())},"message":${ndjsonString(Base64.getEncoder().encodeToString(message))}}"""
                out.write((line + "\n").toByteArray(Charsets.UTF_8))
                out.flush()
            }
            readReplyWith(process, TIMEOUT_MS, ByteArray(MAX_REPLY_BYTES + 1), SignResult::Refused, ::parseSign)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            SignResult.Refused("interrupted")
        } catch (_: java.io.IOException) {
            SignResult.Refused("invalid_reply")
        } finally {
            process.destroyForcibly()
        }
    }

    /** The `sign` reply parsing, separable from the process run for tests. */
    internal fun parseSign(replyBytes: ByteArray): SignResult {
        val reply =
            try {
                if (replyBytes.size > MAX_REPLY_BYTES) return SignResult.Refused("invalid_reply")
                kotlinx.serialization.json.Json.parseToJsonElement(replyBytes.decodeToString().trim())
            } catch (_: Exception) {
                return SignResult.Refused("invalid_reply")
            } finally {
                replyBytes.fill(0)
            }
        if (reply !is kotlinx.serialization.json.JsonObject) return SignResult.Refused("invalid_reply")
        val signature = (reply["signature"] as? kotlinx.serialization.json.JsonPrimitive)?.takeIf { it.isString }?.content
        if (signature != null) {
            return try {
                SignResult.Signed(Base64.getDecoder().decode(signature))
            } catch (_: IllegalArgumentException) {
                SignResult.Refused("invalid_reply")
            }
        }
        val error = (reply["error"] as? kotlinx.serialization.json.JsonPrimitive)?.takeIf { it.isString }?.content
            ?: return SignResult.Refused("invalid_reply")
        return SignResult.Refused(if (ERROR_CODE.matches(error)) error else "invalid_error_code")
    }

    /** Runs [helperPath] for [secretKind] and parses its reply. */
    fun run(
        helperPath: Path,
        secretKind: String,
        keyring: Path,
        context: RequestContext? = null,
    ): Result {
        val process =
            try {
                helperProcessBuilder(helperPath).start()
            } catch (_: Exception) {
                return Result.Hard("spawn_failed")
            }
        return try {
            process.outputStream.use { out ->
                out.write((requestLine(secretKind, keyring, context) + "\n").toByteArray(Charsets.UTF_8))
                out.flush()
            }
            readReply(process)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            Result.Hard("interrupted")
        } catch (_: java.io.IOException) {
            Result.Hard("invalid_reply")
        } finally {
            process.destroyForcibly()
        }
    }

    /**
     * The helper's process builder: no passphrase variables ([childProcessBuilder]); stderr is discarded, since nothing
     * reads it and a helper that fills the pipe buffer before it answers would stall until the timeout.
     */
    internal fun helperProcessBuilder(helperPath: Path): ProcessBuilder =
        childProcessBuilder(listOf(helperPath.toString())).redirectError(ProcessBuilder.Redirect.DISCARD)

    // The codes of the protocol are short snake-case tokens. Anything else is a helper bug or an attempt to forge a log
    // line or smuggle text into a refusal, and never leaves this file.
    private val ERROR_CODE = Regex("[a-z0-9_]{1,64}")

    private const val MAX_REPLY_BYTES = 64 * 1024

    // Bounded daemon reader thread avoids blocking indefinitely on Windows pipes or child-held stdout.
    internal fun readReply(
        process: Process,
        timeoutMs: Long = TIMEOUT_MS,
        buffer: ByteArray = ByteArray(MAX_REPLY_BYTES + 1),
    ): Result = readReplyWith(process, timeoutMs, buffer, Result::Hard, ::parse)

    // [hard] makes the reply type's failure for a code, [parser] its reply from the one line.
    private fun <R> readReplyWith(
        process: Process,
        timeoutMs: Long,
        buffer: ByteArray,
        hard: (String) -> R,
        parser: (ByteArray) -> R,
    ): R {
        val abandoned = java.util.concurrent.atomic.AtomicBoolean(false)
        var count = 0
        var failed = false
        val reader =
            Thread {
                try {
                    process.inputStream.use { stream ->
                        while (count < buffer.size) {
                            val read = stream.read(buffer, count, buffer.size - count)
                            if (read < 0) break
                            val newline = (count until count + read).firstOrNull { buffer[it] == '\n'.code.toByte() }
                            if (newline != null) {
                                // The protocol is one line: the reply ends here, whatever the helper still holds open.
                                buffer.fill(0, newline, count + read)
                                count = newline
                                break
                            }
                            count += read
                        }
                    }
                } catch (_: java.io.IOException) {
                    failed = true
                } finally {
                    if (abandoned.get()) buffer.fill(0)
                }
            }.apply { isDaemon = true }
        reader.start()
        reader.join(timeoutMs)
        if (reader.isAlive) {
            abandoned.set(true)
            process.destroyForcibly()
            reader.join(1_000)
            // A read that is still blocked writes nothing before it returns, and then wipes in its finally.
            buffer.fill(0)
            return hard("timeout")
        }
        return try {
            if (failed || count > MAX_REPLY_BYTES) hard("invalid_reply") else parser(buffer.copyOf(count))
        } finally {
            buffer.fill(0)
        }
    }

    /** The reply parsing, separable from the process run for tests. */
    internal fun parse(replyBytes: ByteArray): Result {
        val reply =
            try {
                if (replyBytes.size > MAX_REPLY_BYTES) return Result.Hard("invalid_reply")
                kotlinx.serialization.json.Json.parseToJsonElement(replyBytes.decodeToString().trim())
            } catch (_: Exception) {
                return Result.Hard("invalid_reply")
            } finally {
                replyBytes.fill(0)
            }
        if (reply !is kotlinx.serialization.json.JsonObject) return Result.Hard("invalid_reply")
        val secret = (reply["secret"] as? kotlinx.serialization.json.JsonPrimitive)?.takeIf { it.isString }?.content
        if (secret != null) return decodeSecret(secret)
        val error = (reply["error"] as? kotlinx.serialization.json.JsonPrimitive)?.takeIf { it.isString }?.content
            ?: return Result.Hard("invalid_reply")
        return when {
            error in SOFT_CODES -> Result.Soft(error)
            ERROR_CODE.matches(error) -> Result.Hard(error)
            else -> Result.Hard("invalid_error_code")
        }
    }

    // The reply's base64 secret as a char array; every intermediate buffer is wiped.
    private fun decodeSecret(secret: String): Result {
        val bytes =
            try {
                Base64.getDecoder().decode(secret)
            } catch (_: IllegalArgumentException) {
                return Result.Hard("invalid_reply")
            }
        // The JSON parser retains immutable encoded text; wipe the mutable plaintext buffers.
        return try {
            val decoded = Charsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(bytes))
            try {
                Result.Secret(CharArray(decoded.remaining()).also { decoded.get(it) })
            } finally {
                if (decoded.hasArray()) decoded.array().fill('\u0000')
            }
        } catch (_: java.nio.charset.CharacterCodingException) {
            Result.Hard("invalid_reply")
        } finally {
            bytes.fill(0)
        }
    }

    /**
     * The chain's guard, not a silent skip: a configured helper that is not a regular file is the hard
     * error `helper_missing`; one whose file or folder others can write, or that neither the current
     * user nor root owns (POSIX), is `helper_untrusted` ([UnlockHelperTrust]).
     */
    internal fun checkConfigured(helperPath: Path): Result.Hard? {
        if (!Files.isRegularFile(helperPath)) return Result.Hard("helper_missing")
        if (UnlockHelperTrust.problem(helperPath) != null) return Result.Hard(UnlockHelperTrust.CODE)
        return null
    }
}
