package org.krost.unidrive.sync

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import org.krost.unidrive.io.grantProblem
import org.krost.unidrive.io.string
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.ipc.PresenceChallengeReply
import org.krost.unidrive.ipc.PresenceEnrolledReply
import org.krost.unidrive.ipc.PresenceRefusalReply
import org.krost.unidrive.ipc.PresenceStatus
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.security.GeneralSecurityException
import java.security.KeyFactory
import java.security.MessageDigest
import java.security.PublicKey
import java.security.Signature
import java.security.interfaces.RSAPublicKey
import java.security.spec.X509EncodedKeySpec

/** Policy controlling which IPC verbs require a presence proof. Defaults to [OFF]. */
enum class PresencePolicy(
    val wire: String,
) {
    OFF("off"),

    DESTRUCTIVE("destructive"),

    ADMIN("admin"),
    ;

    fun guards(verb: String): Boolean =
        when (this) {
            OFF -> false
            DESTRUCTIVE -> verb in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS
            ADMIN ->
                verb in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS ||
                    (IpcAuth.VERB_CLASSES[verb] == IpcAuth.VerbClass.ADMIN && verb !in PresenceProofs.VERBS)
        }

    companion object {
        /** Parses `require_presence` in [section]; unset defaults to [OFF], invalid values throw. */
        fun parse(
            value: String?,
            section: String = "[general]",
        ): PresencePolicy =
            if (value == null) {
                OFF
            } else {
                entries.firstOrNull { it.wire == value }
                    ?: throw ConfigValueException("$section require_presence must be \"off\", \"destructive\" or \"admin\", got \"$value\"")
            }

        /** Profile override [own] (including "off") takes precedence over [general]. */
        fun effective(
            general: String?,
            own: String?,
            profile: String,
        ): PresencePolicy = if (own != null) parse(own, "[providers.$profile]") else parse(general)
    }
}

/**
 * Verifies RSA presence proofs for guarded IPC verbs; see docs/dev/specs/ipc-authentication.md section 4a
 * and docs/dev/specs/presence-destructive-verbs-design.md ("Recorded limit" covers lack of key attestation).
 */
class PresenceProofs(
    private val anchorFile: Path,
    private val profileName: String,
    val policy: PresencePolicy,
    // True if the passphrase opens vault.enc; null refuses first enrollment.
    private val passphraseMatches: ((CharArray) -> Boolean)?,
    private val nonces: () -> ByteArray = { IpcAuth.randomBytes(NONCE_BYTES) },
    private val nowNanos: () -> Long = System::nanoTime,
    failureDelayMs: Long = FAILURE_DELAY_MS,
    private val grantProblem: (Path) -> String? = { OwnerOnly.grantProblem(it) },
    private val backoff: GuessBackoff = GuessBackoff(failureDelayMs),
) {
    private class Issued(
        val caller: String,
        val target: String,
        val paramsHash: String,
        val expiresAtNanos: Long,
    )

    private val issued = LinkedHashMap<String, Issued>()

    // Serializes enrollment so the first-vs-rotation check and anchor write are atomic.
    private val enrollment = Mutex()

    @Volatile private var anchor: PublicKey? = loadAnchor()

    val enrolled: Boolean get() = anchor != null

    fun withCapability(capabilitiesJson: String): String {
        if (!enrolled) return capabilitiesJson
        val open = capabilitiesJson.trimEnd().removeSuffix("]")
        return if (open.trim() == "[") "[\"$CAPABILITY\"]" else "$open,\"$CAPABILITY\"]"
    }

    fun statusJson(): String = IpcWire.encode(PresenceStatus.serializer(), PresenceStatus(policy.wire, enrolled))

    /** Serves `presence.challenge` after awaiting any active wrong-passphrase backoff. */
    suspend fun challengeVerb(
        jsonRequest: String,
        caller: String,
    ): String {
        backoff.awaitQuiet()
        return challenge(jsonRequest, caller)
    }

    /** Issues a single-use nonce bound to target and params hash; caps per-caller and total outstanding nonces. */
    fun challenge(
        jsonRequest: String,
        caller: String = "",
    ): String {
        val body = parseObject(jsonRequest)
        val target = body?.string("target")?.takeIf { TARGET.matches(it) } ?: return INVALID_TARGET
        val paramsHash = body.string("params_hash")?.takeIf { IpcAuth.decode(it)?.size == HASH_BYTES } ?: return INVALID_PARAMS_HASH
        val nonce = IpcAuth.encode(nonces())
        synchronized(issued) {
            val now = nowNanos()
            issued.values.removeIf { it.expiresAtNanos - now <= 0 }
            val own = issued.entries.filter { it.value.caller == caller }.map { it.key }
            own.take((own.size - MAX_OUTSTANDING + 1).coerceAtLeast(0)).forEach { issued.remove(it) }
            while (issued.size >= MAX_OUTSTANDING_TOTAL) issued.remove(issued.keys.first())
            issued[nonce] = Issued(caller, target, paramsHash, now + NONCE_TTL_MS * NANOS_PER_MS)
        }
        return PresenceChallengeReply(nonce = nonce, expiresInMs = NONCE_TTL_MS).encode()
    }

    /** Returns null if the verb is allowed, or the JSON refusal reply. */
    fun gate(
        verb: String?,
        line: String,
    ): String? {
        if (verb == null || !policy.guards(verb)) return null
        val body = parseObject(line)
        val proof = body?.get("presence") as? JsonObject
        val nonce = proof?.string("nonce")
        val signature = proof?.string("signature")
        val key = anchor
        if (key == null || nonce == null || signature == null) return refusal(PRESENCE_REQUIRED, verb, enrolled = key != null)
        val token = checkProof(key, nonce, signature, verb, paramsHash(body, GUARDED_UNSIGNED)) ?: return null
        log.warn("IPC: {} refused ({})", verb, token)
        return refusal(token, verb)
    }

    suspend fun enroll(jsonRequest: String): String {
        if (policy == PresencePolicy.OFF) return PRESENCE_DISABLED
        val body = parseObject(jsonRequest) ?: return INVALID_PUBLIC_KEY
        val encoded = body.string("public_key")?.let { IpcAuth.decode(it) } ?: return INVALID_PUBLIC_KEY
        val newKey = rsaKey(encoded) ?: return INVALID_PUBLIC_KEY
        val nonce = body.string("nonce")
        val signature = body.string("signature")
        if (nonce == null || signature == null) return MISSING_PROOF
        val passphrase = body.string("passphrase")?.toCharArray()
        try {
            return enrollment.withLock { enrollLocked(body, encoded, newKey, nonce, signature, passphrase) }
        } finally {
            passphrase?.fill('\u0000')
        }
    }

    private suspend fun enrollLocked(
        body: JsonObject,
        encoded: ByteArray,
        newKey: PublicKey,
        nonce: String,
        signature: String,
        passphrase: CharArray?,
    ): String {
        val paramsHash = paramsHash(body, ENROLL_UNSIGNED)
        // The nonce is spent first: every attempt, a passphrase guess included, needs a new challenge.
        val entry = take(nonce)
        val possession = checkEntry(entry, ENROLL, paramsHash) ?: verifyOrInvalid(newKey, message(profileName, ENROLL, paramsHash, nonce), signature)
        if (possession != null) return refusal(possession, ENROLL)
        val current = anchor
        if (current == null) {
            if (passphrase == null) return PASSPHRASE_REQUIRED
            val matches = passphraseMatches ?: return VAULT_ABSENT
            // A vault that vanished or cannot be read since the daemon started is no vault: a worded refusal, not a thrown handler.
            val refused =
                backoff.oneAtATime {
                    when (try { matches(passphrase) } catch (_: IOException) { null }) {
                        null -> VAULT_ABSENT
                        false -> BAD_PASSPHRASE.also { backoff.failed(ENROLL) }
                        true -> null.also { backoff.succeeded() }
                    }
                }
            if (refused != null) return refused
        } else {
            val anchorSignature = body.string("anchor_signature") ?: return refusal(PRESENCE_REQUIRED, ENROLL, enrolled = true)
            verifyOrInvalid(current, message(profileName, ENROLL, paramsHash, nonce), anchorSignature)?.let { return refusal(it, ENROLL) }
        }
        try {
            writeAnchor(encoded)
        } catch (e: IOException) {
            LogPath.warn(log, "presence: the anchor cannot be written: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
            return ANCHOR_WRITE_FAILED
        }
        anchor = newKey
        log.info("presence: anchor {} for profile '{}'", if (current == null) "enrolled" else "rotated", profileName)
        return PresenceEnrolledReply(rotated = current != null, anchor = fingerprint(encoded)).encode()
    }

    // The refusal token for a proof that does not hold, or null when it holds.
    private fun checkProof(
        key: PublicKey,
        nonce: String,
        signature: String,
        verb: String,
        paramsHash: String,
    ): String? = checkEntry(take(nonce), verb, paramsHash) ?: verifyOrInvalid(key, message(profileName, verb, paramsHash, nonce), signature)

    private fun checkEntry(
        entry: Issued?,
        verb: String,
        paramsHash: String,
    ): String? =
        when {
            entry == null -> PRESENCE_INVALID
            entry.expiresAtNanos - nowNanos() <= 0 -> PRESENCE_EXPIRED
            entry.target != verb || entry.paramsHash != paramsHash -> PRESENCE_INVALID
            else -> null
        }

    private fun take(nonce: String): Issued? = synchronized(issued) { issued.remove(nonce) }

    private fun verifyOrInvalid(
        key: PublicKey,
        message: ByteArray,
        signature: String,
    ): String? {
        val bytes = IpcAuth.decode(signature) ?: return PRESENCE_INVALID
        return if (verifySignature(key, message, bytes)) null else PRESENCE_INVALID
    }

    private fun loadAnchor(): PublicKey? = loadAnchor(anchorFile)

    private fun writeAnchor(encoded: ByteArray) {
        OwnerOnlyAtomicWrite.replace(
            anchorFile,
            (IpcAuth.encode(encoded) + "\n").toByteArray(Charsets.US_ASCII),
            verify = { temp -> grantProblem(temp)?.let { throw IOException("the new anchor file is not owner-only, $it") } },
        )
    }

    companion object {
        private val log = LoggerFactory.getLogger(PresenceProofs::class.java)

        const val ENROLL: String = "presence.enroll"
        const val CHALLENGE: String = "presence.challenge"
        val VERBS: Set<String> = setOf(ENROLL, CHALLENGE)
        const val CAPABILITY: String = "user-presence:v1"
        const val ANCHOR_FILE: String = "presence.anchor"
        const val NONCE_BYTES: Int = 32
        const val NONCE_TTL_MS: Long = 60_000
        const val MAX_OUTSTANDING: Int = 32
        const val MAX_OUTSTANDING_TOTAL: Int = 1024
        const val FAILURE_DELAY_MS: Long = 250
        const val MIN_RSA_BITS: Int = 2048
        private const val HASH_BYTES = 32
        private const val NANOS_PER_MS = 1_000_000L
        private const val ALGORITHM = "SHA256withRSA"
        private val TARGET = Regex("^[a-z][a-z0-9_.]{0,63}$")

        // The members a proof does not bind: the verb (bound by itself) and the proof.
        private val GUARDED_UNSIGNED = setOf("verb", "presence")
        private val ENROLL_UNSIGNED = setOf("verb", "nonce", "signature", "anchor_signature", "passphrase")

        private const val PRESENCE_REQUIRED = "presence_required"
        private const val PRESENCE_INVALID = "presence_invalid"
        private const val PRESENCE_EXPIRED = "presence_expired"
        private val PRESENCE_DISABLED = ErrorReply(error = IpcErrorTokens.PresenceDisabled.token).encode()
        private val INVALID_TARGET = ErrorReply(error = IpcErrorTokens.InvalidTarget.token).encode()
        private val INVALID_PARAMS_HASH = ErrorReply(error = IpcErrorTokens.InvalidParamsHash.token).encode()
        private val INVALID_PUBLIC_KEY = ErrorReply(error = IpcErrorTokens.InvalidPublicKey.token).encode()
        private val MISSING_PROOF = ErrorReply(error = IpcErrorTokens.MissingProof.token).encode()
        private val PASSPHRASE_REQUIRED = ErrorReply(error = IpcErrorTokens.PassphraseRequired.token).encode()
        private val VAULT_ABSENT = ErrorReply(error = IpcErrorTokens.VaultAbsent.token).encode()
        private val BAD_PASSPHRASE = ErrorReply(error = IpcErrorTokens.VaultBadPassphrase.token).encode()
        private val ANCHOR_WRITE_FAILED = ErrorReply(error = IpcErrorTokens.AnchorWriteFailed.token).encode()

        private fun refusal(
            token: String,
            verb: String,
            enrolled: Boolean? = null,
        ): String = PresenceRefusalReply(error = token, verb = verb, enrolled = enrolled).encode()

        /** The bytes a client signs: `unidrive-presence-v1|<utf8-len>:<profile>|<verb>|<params_hash>|<nonce>` in UTF-8. */
        fun message(
            profile: String,
            verb: String,
            paramsHash: String,
            nonce: String,
        ): ByteArray = "${FrozenNames.IPC_PRESENCE_LABEL}|${profile.toByteArray(Charsets.UTF_8).size}:$profile|$verb|$paramsHash|$nonce".toByteArray(Charsets.UTF_8)

        /** base64url (unpadded) of SHA-256 over the UTF-8 of [canonical] of [params]. */
        fun paramsHash(params: JsonObject): String = IpcAuth.encode(MessageDigest.getInstance("SHA-256").digest(canonical(params).toByteArray(Charsets.UTF_8)))

        private fun paramsHash(
            request: JsonObject,
            unsigned: Set<String>,
        ): String = paramsHash(JsonObject(request.filterKeys { it !in unsigned }))

        /**
         * The canonical text of [element]: no whitespace, object members sorted by name (UTF-16 code units, as RFC 8785),
         * strings with JSON's short escapes, numbers as their literal (a client writes integers without fraction or exponent).
         */
        fun canonical(element: JsonElement): String =
            when (element) {
                is JsonObject -> element.entries.sortedBy { it.key }.joinToString(",", "{", "}") { (k, v) -> "${JsonPrimitive(k)}:${canonical(v)}" }
                is JsonArray -> element.joinToString(",", "[", "]") { canonical(it) }
                JsonNull -> "null"
                is JsonPrimitive -> element.toString()
            }

        private fun fingerprint(encoded: ByteArray): String = IpcAuth.encode(MessageDigest.getInstance("SHA-256").digest(encoded))

        /** True when [signature] is `SHA256withRSA` over [message] under [anchor]. */
        fun verifySignature(
            anchor: PublicKey,
            message: ByteArray,
            signature: ByteArray,
        ): Boolean =
            try {
                Signature.getInstance(ALGORITHM).run {
                    initVerify(anchor)
                    update(message)
                    verify(signature)
                }
            } catch (_: GeneralSecurityException) {
                false
            }

        /** The RSA public key stored in [file], or null when there is none or it is not an RSA key of [MIN_RSA_BITS]. */
        fun loadAnchor(file: Path): PublicKey? {
            if (!Files.exists(file)) return null
            val key = runCatching { IpcAuth.decode(Files.readString(file, Charsets.US_ASCII).trim())?.let(::rsaKey) }.getOrNull()
            if (key == null) {
                log.warn("presence: {} does not hold an RSA public key; no anchor is enrolled", LogPath.of(file))
                log.debug("presence: the anchor without an RSA public key is {}", file)
            }
            return key
        }

        private fun rsaKey(encoded: ByteArray): PublicKey? =
            runCatching { KeyFactory.getInstance("RSA").generatePublic(X509EncodedKeySpec(encoded)) }
                .getOrNull()
                ?.takeIf { (it as? RSAPublicKey)?.modulus?.bitLength()?.let { bits -> bits >= MIN_RSA_BITS } == true }

        private fun parseObject(line: String): JsonObject? = runCatching { Json.parseToJsonElement(line) as? JsonObject }.getOrNull()
    }
}
