package org.krost.unidrive.sync

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.Assume.assumeTrue
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.grantProblem
import org.slf4j.LoggerFactory
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.security.Signature
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * Presence proofs (gkrost/unidrive-cli#798, docs/dev/specs/ipc-authentication.md section 4a) without a socket:
 * the policy table, the bound single-use nonces, the anchor rules and the capability. One test per invariant;
 * the live-socket replay is `sessions/presence-destructive.ndjson` in IpcContractCorpusTest.
 */
class PresenceProofsTest {
    private lateinit var dir: Path
    private var now = 1_700_000_000_000L
    private var counter = 0
    private val passphrase = "right-pass"

    // The items_hash of one and of two approved deletes (the sweep fixtures' item list, gkrost/unidrive-cli#798).
    private val hashOneItem = "siQIjmaWlNJ4fqMiwmrrnae-gW5KDpmubLR1eflBo5Q"
    private val hashTwoItems = "pguEt6-tzwWu9okCjXa2aN_7ov5wNbDcTvb-j3UP9Fw"

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("presence-proofs-test")
    }

    @AfterTest
    fun tearDown() {
        dir.toFile().deleteRecursively()
    }

    private fun proofs(
        policy: PresencePolicy = PresencePolicy.DESTRUCTIVE,
        vault: Boolean = true,
        backoff: GuessBackoff = GuessBackoff(0),
        matches: (CharArray) -> Boolean = { it.concatToString() == passphrase },
    ) = PresenceProofs(
        anchorFile = dir.resolve(PresenceProofs.ANCHOR_FILE),
        profileName = "p1",
        policy = policy,
        passphraseMatches = if (vault) matches else null,
        nonces = { ByteArray(PresenceProofs.NONCE_BYTES).also { java.nio.ByteBuffer.wrap(it).putInt(++counter) } },
        nowNanos = { now * 1_000_000 },
        failureDelayMs = 0,
        backoff = backoff,
    )

    private fun keyPair(): KeyPair = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()

    private fun sign(
        key: KeyPair,
        message: ByteArray,
    ): String =
        IpcAuth.encode(
            Signature.getInstance("SHA256withRSA").run {
                initSign(key.private)
                update(message)
                sign()
            },
        )

    private fun obj(json: String): JsonObject = Json.parseToJsonElement(json).jsonObject

    private fun error(reply: String?): String? = reply?.let { obj(it)["error"]?.jsonPrimitive?.content }

    private fun spki(key: KeyPair): String = IpcAuth.encode(key.public.encoded)

    /** A nonce from presence.challenge for [target] over [params] (the members the proof binds). */
    private fun challenge(
        p: PresenceProofs,
        target: String,
        params: JsonObject,
        caller: String = "",
    ): String {
        val reply = obj(p.challenge("""{"verb":"presence.challenge","target":"$target","params_hash":"${PresenceProofs.paramsHash(params)}"}""", caller))
        assertEquals(true, reply["ok"]?.jsonPrimitive?.content?.toBoolean(), "challenge refused: $reply")
        return reply.getValue("nonce").jsonPrimitive.content
    }

    /** The `presence` member of a guarded request: a fresh nonce for [target] over [params], signed with [key]. */
    private fun proof(
        p: PresenceProofs,
        key: KeyPair,
        target: String = "auth.logout",
        params: JsonObject = JsonObject(emptyMap()),
        caller: String = "",
    ): String {
        val nonce = challenge(p, target, params, caller)
        val signature = sign(key, PresenceProofs.message("p1", target, PresenceProofs.paramsHash(params), nonce))
        return """{"nonce":"$nonce","signature":"$signature"}"""
    }

    /** A presence.enroll request for [key]: its possession proof, and either the passphrase or the current anchor's proof. */
    private fun enrollRequest(
        p: PresenceProofs,
        key: KeyPair,
        passphrase: String? = null,
        current: KeyPair? = null,
    ): String {
        val params = JsonObject(mapOf("public_key" to JsonPrimitive(spki(key))))
        val nonce = challenge(p, PresenceProofs.ENROLL, params)
        val message = PresenceProofs.message("p1", PresenceProofs.ENROLL, PresenceProofs.paramsHash(params), nonce)
        return buildString {
            append("""{"verb":"presence.enroll","public_key":"${spki(key)}","nonce":"$nonce","signature":"${sign(key, message)}"""")
            if (passphrase != null) append(""","passphrase":"$passphrase"""")
            if (current != null) append(""","anchor_signature":"${sign(current, message)}"""")
            append("}")
        }
    }

    private suspend fun enrolled(
        p: PresenceProofs,
        key: KeyPair,
    ) {
        val reply = obj(p.enroll(enrollRequest(p, key, passphrase = passphrase)))
        assertEquals("true", reply["ok"]?.jsonPrimitive?.content, "first enrollment refused: $reply")
    }

    // ── the policy table ───────────────────────────────────────────────────────────────────────

    @Test
    fun policy_off_guards_no_verb() {
        for (verb in IpcAuth.VERB_CLASSES.keys) assertFalse(PresencePolicy.OFF.guards(verb), verb)
    }

    @Test
    fun policy_destructive_guards_exactly_the_destructive_table() {
        assertEquals(
            IpcAuth.PRESENCE_DESTRUCTIVE_VERBS,
            IpcAuth.VERB_CLASSES.keys.filter { PresencePolicy.DESTRUCTIVE.guards(it) }.toSet(),
        )
        assertEquals(setOf("auth.logout", "deletes.sweep_begin", "trash.empty", "trash.purge", "versions.restore"), IpcAuth.PRESENCE_DESTRUCTIVE_VERBS)
    }

    @Test
    fun policy_admin_guards_every_admin_verb_but_the_presence_verbs() {
        val admin = IpcAuth.VERB_CLASSES.filterValues { it == IpcAuth.VerbClass.ADMIN }.keys - PresenceProofs.VERBS
        assertEquals(admin, IpcAuth.VERB_CLASSES.keys.filter { PresencePolicy.ADMIN.guards(it) }.toSet())
        assertFalse(PresencePolicy.ADMIN.guards("no.such.verb"), "an unregistered verb stays unknown_verb, not presence_required")
    }

    @Test
    fun policy_parse_defaults_to_off_and_refuses_an_unknown_value() {
        assertEquals(PresencePolicy.OFF, PresencePolicy.parse(null))
        assertEquals(PresencePolicy.DESTRUCTIVE, PresencePolicy.parse("destructive"))
        assertEquals(PresencePolicy.ADMIN, PresencePolicy.parse("admin"))
        assertFailsWith<IllegalArgumentException> { PresencePolicy.parse("destructve") }
    }

    @Test
    fun an_unguarded_verb_passes_the_gate_without_a_proof() {
        assertNull(proofs().gate("daemon.status", """{"verb":"daemon.status"}"""))
        assertNull(proofs(PresencePolicy.OFF).gate("auth.logout", """{"verb":"auth.logout"}"""))
    }

    // ── proofs for guarded verbs ───────────────────────────────────────────────────────────────

    @Test
    fun a_guarded_verb_without_an_anchor_is_refused_presence_required() {
        val reply = obj(proofs().gate("auth.logout", """{"verb":"auth.logout"}""")!!)
        assertEquals("presence_required", reply["error"]?.jsonPrimitive?.content)
        assertEquals("false", reply["enrolled"]?.jsonPrimitive?.content)
    }

    @Test
    fun a_guarded_verb_without_a_proof_is_refused_presence_required() =
        runTest {
            val p = proofs()
            enrolled(p, keyPair())
            val reply = obj(p.gate("auth.logout", """{"verb":"auth.logout"}""")!!)
            assertEquals("presence_required", reply["error"]?.jsonPrimitive?.content)
            assertEquals("true", reply["enrolled"]?.jsonPrimitive?.content)
            assertEquals("auth.logout", reply["verb"]?.jsonPrimitive?.content)
        }

    @Test
    fun a_guarded_verb_with_a_valid_proof_passes_the_gate() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(p, key)}}"""))
        }

    // ── the held-delete sweep token (gkrost/unidrive-cli#798): the begin's proof binds count and items_hash ──

    @Test
    fun a_sweep_begin_proof_binds_the_count_and_the_items_hash() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val bound = JsonObject(mapOf("count" to JsonPrimitive(2), "items_hash" to JsonPrimitive(hashTwoItems)))
            // A proof for one list never authorises the begin of another one, nor of another count.
            val forOther =
                """{"verb":"deletes.sweep_begin","count":2,"items_hash":"$hashOneItem","presence":${proof(p, key, "deletes.sweep_begin", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("deletes.sweep_begin", forOther)), "a proof for another list is worthless")
            val forOtherCount =
                """{"verb":"deletes.sweep_begin","count":3,"items_hash":"$hashTwoItems","presence":${proof(p, key, "deletes.sweep_begin", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("deletes.sweep_begin", forOtherCount)), "a proof for another count is worthless")
            val forBound =
                """{"verb":"deletes.sweep_begin","count":2,"items_hash":"$hashTwoItems","presence":${proof(p, key, "deletes.sweep_begin", bound)}}"""
            assertNull(p.gate("deletes.sweep_begin", forBound), "the proof of the exact list lets its begin through")
        }

    // ── trash.empty (presence-destructive-verbs-design.md section 3.2): the proof binds expected_count when sent ──

    @Test
    fun trash_empty_without_a_proof_is_refused_presence_required_and_passes_under_policy_off() =
        runTest {
            val p = proofs()
            enrolled(p, keyPair())
            assertEquals("presence_required", error(p.gate("trash.empty", """{"verb":"trash.empty","expected_count":2}""")))
            assertNull(proofs(PresencePolicy.OFF).gate("trash.empty", """{"verb":"trash.empty","expected_count":2}"""), "require_presence off asks nothing")
        }

    @Test
    fun trash_empty_proof_does_not_cover_other_expected_count() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val bound = JsonObject(mapOf("expected_count" to JsonPrimitive(2)))
            val forOther = """{"verb":"trash.empty","expected_count":3,"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.empty", forOther)), "a proof for another count is worthless")
            val withoutCount = """{"verb":"trash.empty","presence":${proof(p, key, "trash.empty", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.empty", withoutCount)), "a proof for a count does not cover emptying whatever is there")
            val forBound = """{"verb":"trash.empty","expected_count":2,"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertNull(p.gate("trash.empty", forBound), "the proof of the exact count lets the empty through")
        }

    @Test
    fun trash_empty_proof_leaves_expected_bytes_unsigned_and_nothing_else() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val bound = JsonObject(mapOf("expected_count" to JsonPrimitive(2)))
            val withBytes = """{"verb":"trash.empty","expected_count":2,"expected_bytes":5,"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertNull(p.gate("trash.empty", withBytes), "expected_bytes can only refuse, so the proof does not cover it")
            val otherCount = """{"verb":"trash.empty","expected_count":3,"expected_bytes":5,"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.empty", otherCount)))
            val otherMember = """{"verb":"trash.empty","expected_count":2,"x":5,"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.empty", otherMember)), "any other member stays bound")
            val ids = JsonObject(mapOf("ids" to JsonArray(listOf(JsonPrimitive("t1")))))
            val otherVerb = """{"verb":"trash.purge","ids":["t1"],"expected_bytes":5,"presence":${proof(p, key, "trash.purge", ids)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.purge", otherVerb)), "only trash.empty has the exception")
        }

    // ── trash.purge (owner decision 2026-12-07): the proof binds the ids array, as the CLI's `trash purge --remote --id` signs it ──

    @Test
    fun trash_purge_without_a_proof_is_refused_presence_required_and_passes_under_policy_off() =
        runTest {
            val p = proofs()
            enrolled(p, keyPair())
            assertEquals("presence_required", error(p.gate("trash.purge", """{"verb":"trash.purge","ids":["t1"]}""")))
            assertNull(proofs(PresencePolicy.OFF).gate("trash.purge", """{"verb":"trash.purge","ids":["t1"]}"""), "require_presence off asks nothing")
        }

    @Test
    fun trash_purge_proof_binds_the_ids_array() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            // The params the CLI's by-id purge hashes (TrashPurgeCommand.purgeRemote): {"ids":[...]} in the order it purges them.
            val bound = buildJsonObject { putJsonArray("ids") { add(JsonPrimitive("t1")); add(JsonPrimitive("t2")) } }
            val forOther = """{"verb":"trash.purge","ids":["t1","t3"],"presence":${proof(p, key, "trash.purge", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.purge", forOther)), "a proof for other ids is worthless")
            val forFewer = """{"verb":"trash.purge","ids":["t1"],"presence":${proof(p, key, "trash.purge", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.purge", forFewer)), "a proof for two ids does not cover one of them")
            val forEmpty = """{"verb":"trash.purge","ids":["t1","t2"],"presence":${proof(p, key, "trash.empty", bound)}}"""
            assertEquals("presence_invalid", error(p.gate("trash.purge", forEmpty)), "a proof for another verb is worthless")
            val forBound = """{"verb":"trash.purge","ids":["t1","t2"],"presence":${proof(p, key, "trash.purge", bound)}}"""
            assertNull(p.gate("trash.purge", forBound), "the proof of the exact ids lets the purge through")
        }

    @Test
    fun a_replayed_proof_is_refused_presence_invalid() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val line = """{"verb":"auth.logout","presence":${proof(p, key)}}"""
            assertNull(p.gate("auth.logout", line))
            assertEquals("presence_invalid", error(p.gate("auth.logout", line)))
        }

    @Test
    fun a_proof_for_another_verb_is_refused_presence_invalid() =
        runTest {
            val p = proofs(PresencePolicy.ADMIN)
            val key = keyPair()
            enrolled(p, key)
            val forLock = proof(p, key, target = "vault.lock")
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$forLock}""")))
        }

    @Test
    fun a_proof_with_a_changed_param_is_refused_presence_invalid() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val forPlain = proof(p, key)
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","force":true,"presence":$forPlain}""")))
        }

    @Test
    fun a_failed_proof_spends_its_nonce() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val good = proof(p, key)
            val nonce = obj(good).getValue("nonce").jsonPrimitive.content
            val bad = """{"nonce":"$nonce","signature":"${IpcAuth.encode(ByteArray(256))}"}"""
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$bad}""")))
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$good}""")))
        }

    @Test
    fun an_expired_nonce_is_refused_presence_expired() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val line = """{"verb":"auth.logout","presence":${proof(p, key)}}"""
            now += PresenceProofs.NONCE_TTL_MS + 1
            assertEquals("presence_expired", error(p.gate("auth.logout", line)))
        }

    @Test
    fun a_signature_under_another_key_is_refused_presence_invalid() =
        runTest {
            val p = proofs()
            enrolled(p, keyPair())
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(p, keyPair())}}""")))
        }

    @Test
    fun the_member_order_of_a_request_does_not_change_its_params_hash() {
        val a = obj("""{"b":1,"a":"x","c":{"z":true,"y":null}}""")
        val b = obj("""{"c":{"y":null,"z":true},"a":"x","b":1}""")
        assertEquals(PresenceProofs.paramsHash(a), PresenceProofs.paramsHash(b))
    }

    @Test
    fun the_fixed_vectors_of_the_spec() {
        // docs/dev/specs/ipc-authentication.md section 4a: canonical params, their hash and the signed message.
        assertEquals("""{"force":true}""", PresenceProofs.canonical(obj("""{ "force" : true }""")))
        val sha = IpcAuth.encode(MessageDigest.getInstance("SHA-256").digest("""{"force":true}""".toByteArray()))
        assertEquals(sha, PresenceProofs.paramsHash(obj("""{"force":true}""")))
        assertEquals("RBNvo1WzZ4oRRq0W9-hknpT7T8If536DEMBg9hyq_4o", PresenceProofs.paramsHash(JsonObject(emptyMap())))
        val nonce = IpcAuth.encode(ByteArray(32) { 1 })
        assertEquals(
            "unidrive-presence-v1|2:p1|auth.logout|RBNvo1WzZ4oRRq0W9-hknpT7T8If536DEMBg9hyq_4o|$nonce",
            PresenceProofs.message("p1", "auth.logout", PresenceProofs.paramsHash(JsonObject(emptyMap())), nonce).decodeToString(),
        )
    }

    @Test
    fun canonical_text_pins_numbers_escapes_repeats_and_member_order() {
        // docs/dev/specs/ipc-authentication.md section 4a, "Test vectors": what a client in another language must reproduce.
        // Numbers keep their literal.
        assertEquals(
            """{"n":[1.0,1e3,-0,123456789012345678901234567890,0.000001]}""",
            PresenceProofs.canonical(obj("""{"n":[1.0,1e3,-0,123456789012345678901234567890,0.000001]}""")),
        )
        // An escape is decoded, and non-ASCII is written as is.
        assertEquals("{\"t\":\"\u00e9\",\"u\":\"\u00e9\"}", PresenceProofs.canonical(obj("""{"t":"\u00e9","u":"\u00e9"}""")))
        // The five short escapes and \u00xx below U+0020; "/", DEL and U+2028 as is.
        assertEquals(
            "{\"s\":\"\u00e9\\u0001/\\\"\\\\\u007f\u2028\"}",
            PresenceProofs.canonical(obj("""{"s":"\u00e9\u0001\/\"\\\u007f\u2028"}""")),
        )
        assertEquals("{\"s\":\"\\b\\f\\n\\r\\t\\u000b\\u001f\"}", PresenceProofs.canonical(obj("""{"s":"\b\f\n\r\t\u000b\u001f"}""")))
        // A repeated member keeps the last.
        assertEquals("""{"a":2}""", PresenceProofs.canonical(obj("""{"a":1,"a":2}""")))
        // Members sort by UTF-16 code unit: a surrogate pair (U+D83D) before U+FF5E, which code point order would reverse.
        assertEquals(
            "{\"s\":1,\"\ud83d\ude00\":2,\"\uff5e\":3}",
            PresenceProofs.canonical(obj("""{"\uff5e":3,"\ud83d\ude00":2,"s":1}""")),
        )
    }

    @Test
    fun a_nonce_expires_by_the_monotonic_clock_alone() =
        runTest {
            var nanos = 5L
            val p =
                PresenceProofs(
                    dir.resolve(PresenceProofs.ANCHOR_FILE), "p1", PresencePolicy.DESTRUCTIVE, { true },
                    nowNanos = { nanos }, failureDelayMs = 0,
                )
            val key = keyPair()
            assertEquals("true", obj(p.enroll(enrollRequest(p, key, passphrase = passphrase)))["ok"]?.jsonPrimitive?.content)
            val line = """{"verb":"auth.logout","presence":${proof(p, key)}}"""
            nanos += (PresenceProofs.NONCE_TTL_MS + 1) * 1_000_000
            assertEquals("presence_expired", error(p.gate("auth.logout", line)))
            val fresh = """{"verb":"auth.logout","presence":${proof(p, key)}}"""
            nanos += (PresenceProofs.NONCE_TTL_MS - 1) * 1_000_000
            assertNull(p.gate("auth.logout", fresh), "just inside the 60 s the nonce still holds")
        }

    @Test
    fun status_json_says_the_policy_and_whether_an_anchor_is_enrolled() =
        runTest {
            val p = proofs(PresencePolicy.ADMIN)
            assertEquals("""{"policy":"admin","enrolled":false}""", p.statusJson())
            enrolled(p, keyPair())
            assertEquals("""{"policy":"admin","enrolled":true}""", p.statusJson())
            Files.deleteIfExists(dir.resolve(PresenceProofs.ANCHOR_FILE))
            assertEquals("""{"policy":"off","enrolled":false}""", proofs(PresencePolicy.OFF).statusJson())
        }

    @Test
    fun a_daemon_without_a_presence_policy_takes_no_enrollment_and_asks_no_passphrase() =
        runTest {
            var checks = 0
            val p =
                PresenceProofs(
                    dir.resolve(PresenceProofs.ANCHOR_FILE), "p1", PresencePolicy.OFF, { checks++ >= 0 },
                    nowNanos = { now * 1_000_000 }, failureDelayMs = 0,
                )
            val reply = p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))
            assertEquals("presence_disabled", error(reply))
            assertEquals(0, checks, "no co-factor work under policy off")
            assertFalse(p.enrolled)
            assertFalse(Files.exists(dir.resolve(PresenceProofs.ANCHOR_FILE)))
        }

    @Test
    fun a_vault_that_cannot_be_read_during_a_first_enrollment_is_a_worded_refusal() =
        runTest {
            val p =
                PresenceProofs(
                    dir.resolve(PresenceProofs.ANCHOR_FILE), "p1", PresencePolicy.DESTRUCTIVE,
                    { throw java.nio.file.NoSuchFileException("vault.enc") },
                    nowNanos = { now * 1_000_000 }, failureDelayMs = 0,
                )
            assertEquals("vault_absent", error(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))))
            assertFalse(p.enrolled)
            assertFalse(Files.exists(dir.resolve(PresenceProofs.ANCHOR_FILE)))
        }

    @Test
    fun a_challenge_with_a_bad_target_or_hash_is_refused() {
        val p = proofs()
        assertEquals("invalid_target", error(p.challenge("""{"verb":"presence.challenge"}""")))
        assertEquals("invalid_target", error(p.challenge("""{"verb":"presence.challenge","target":"a|b"}""")))
        assertEquals("invalid_params_hash", error(p.challenge("""{"verb":"presence.challenge","target":"auth.logout"}""")))
        assertEquals("invalid_params_hash", error(p.challenge("""{"verb":"presence.challenge","target":"auth.logout","params_hash":"AAAA"}""")))
    }

    @Test
    fun outstanding_nonces_are_bounded() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val first = proof(p, key)
            repeat(PresenceProofs.MAX_OUTSTANDING) { challenge(p, "auth.logout", JsonObject(emptyMap())) }
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$first}""")), "the oldest nonce was dropped")
        }

    @Test
    fun a_callers_outstanding_nonce_survives_another_caller_issuing_100_challenges() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val first = proof(p, key, caller = "A")
            repeat(100) { challenge(p, "auth.logout", JsonObject(emptyMap()), caller = "B") }
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":$first}"""), "B's challenges evict only B's own nonces")
        }

    @Test
    fun a_callers_challenge_past_its_quota_evicts_its_own_oldest() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val oldest = proof(p, key, caller = "A")
            val second = proof(p, key, caller = "A")
            val other = proof(p, key, caller = "B")
            repeat(PresenceProofs.MAX_OUTSTANDING - 1) { challenge(p, "auth.logout", JsonObject(emptyMap()), caller = "A") }
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$oldest}""")), "A's 33rd drops A's oldest")
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":$second}"""), "and only that one")
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":$other}"""), "B's nonce is untouched")
        }

    @Test
    fun the_nonce_table_as_a_whole_is_bounded() =
        runTest {
            val p = proofs()
            val key = keyPair()
            enrolled(p, key)
            val first = proof(p, key, caller = "c0")
            repeat(PresenceProofs.MAX_OUTSTANDING_TOTAL - 1) { challenge(p, "auth.logout", JsonObject(emptyMap()), caller = "c${it + 1}") }
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":$first}"""), "the table holds MAX_OUTSTANDING_TOTAL")
            val second = proof(p, key, caller = "x")
            repeat(PresenceProofs.MAX_OUTSTANDING_TOTAL) { challenge(p, "auth.logout", JsonObject(emptyMap()), caller = "d$it") }
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":$second}""")), "past it the oldest of all goes")
        }

    @Test
    fun wrong_enrollment_passphrases_grow_the_delay_and_the_right_one_resets_it() =
        runTest {
            val waits = mutableListOf<Long>()
            val p = proofs(backoff = GuessBackoff(delayFn = { waits += it }))
            repeat(3) { assertEquals("vault_bad_passphrase", error(p.enroll(enrollRequest(p, keyPair(), passphrase = "wrong")))) }
            assertEquals(listOf(250L, 500L, 1_000L), waits)
            assertEquals(true, obj(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase)))["ok"]?.jsonPrimitive?.content?.toBoolean())
            assertEquals(3, waits.size, "the right passphrase answers without a delay")
        }

    @Test
    fun an_enrollment_passphrase_check_waits_while_another_verbs_wrong_guess_serves_its_delay() =
        runTest {
            val release = CompletableDeferred<Unit>()
            val backoff = GuessBackoff(delayFn = { release.await() })
            var checks = 0
            val p = proofs(backoff = backoff, matches = { checks++; false })
            val request = enrollRequest(p, keyPair(), passphrase = "wrong")
            val unlockGuess = launch { backoff.oneAtATime { backoff.failed("vault.unlock") } }
            runCurrent()
            val enroll = launch { p.enroll(request) }
            runCurrent()
            assertEquals(0, checks, "the enrollment's check queues behind the vault.unlock guess's delay")
            release.complete(Unit)
            unlockGuess.join()
            enroll.join()
            assertEquals(1, checks)
        }

    @Test
    fun the_served_challenge_waits_out_the_delay_of_a_wrong_guess_and_only_then() =
        runTest {
            var nanos = 0L
            val waits = mutableListOf<Long>()
            val p = proofs(backoff = GuessBackoff(delayFn = { waits += it }, nowNanos = { nanos }))
            val request = """{"verb":"presence.challenge","target":"auth.logout","params_hash":"${PresenceProofs.paramsHash(JsonObject(emptyMap()))}"}"""
            p.challengeVerb(request, "A")
            assertEquals(emptyList(), waits, "no wrong guess, no wait")
            p.enroll(enrollRequest(p, keyPair(), passphrase = "wrong"))
            nanos += 100 * 1_000_000L
            assertEquals(true, obj(p.challengeVerb(request, "B"))["ok"]?.jsonPrimitive?.content?.toBoolean())
            assertEquals(listOf(250L, 150L), waits, "another caller's challenge waits what is left of the 250 ms")
        }

    // ── the anchor ─────────────────────────────────────────────────────────────────────────────

    @Test
    fun the_first_enrollment_without_the_passphrase_is_refused() =
        runTest {
            val p = proofs()
            assertEquals("passphrase_required", error(p.enroll(enrollRequest(p, keyPair()))))
            assertFalse(p.enrolled)
            assertFalse(Files.exists(dir.resolve(PresenceProofs.ANCHOR_FILE)))
        }

    @Test
    fun the_first_enrollment_with_a_wrong_passphrase_is_refused() =
        runTest {
            val p = proofs()
            assertEquals("vault_bad_passphrase", error(p.enroll(enrollRequest(p, keyPair(), passphrase = "wrong"))))
            assertFalse(p.enrolled)
        }

    @Test
    fun the_first_enrollment_without_a_vault_is_refused() =
        runTest {
            val p = proofs(vault = false)
            assertEquals("vault_absent", error(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))))
            assertFalse(p.enrolled)
        }

    @Test
    fun an_enrollment_without_a_possession_proof_of_the_new_key_is_refused() =
        runTest {
            val p = proofs()
            val key = keyPair()
            val params = JsonObject(mapOf("public_key" to JsonPrimitive(spki(key))))
            val nonce = challenge(p, PresenceProofs.ENROLL, params)
            val byOther = sign(keyPair(), PresenceProofs.message("p1", PresenceProofs.ENROLL, PresenceProofs.paramsHash(params), nonce))
            val reply = p.enroll("""{"verb":"presence.enroll","public_key":"${spki(key)}","nonce":"$nonce","signature":"$byOther","passphrase":"$passphrase"}""")
            assertEquals("presence_invalid", error(reply))
            assertEquals("missing_proof", error(p.enroll("""{"verb":"presence.enroll","public_key":"${spki(key)}","passphrase":"$passphrase"}""")))
            assertEquals("invalid_public_key", error(p.enroll("""{"verb":"presence.enroll","public_key":"AAAA"}""")))
            assertFalse(p.enrolled)
        }

    @Test
    fun the_first_enrollment_with_the_passphrase_stores_an_owner_only_anchor() =
        runTest {
            val p = proofs()
            val key = keyPair()
            val reply = obj(p.enroll(enrollRequest(p, key, passphrase = passphrase)))
            assertEquals("false", reply["rotated"]?.jsonPrimitive?.content)
            assertEquals(IpcAuth.encode(MessageDigest.getInstance("SHA-256").digest(key.public.encoded)), reply["anchor"]?.jsonPrimitive?.content)
            assertTrue(p.enrolled)
            val file = dir.resolve(PresenceProofs.ANCHOR_FILE)
            assertEquals(spki(key), Files.readString(file).trim())
            if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                assertNull(OwnerOnly.grantProblem(file), "the anchor is owner-only")
            }
            // A new daemon start reads the anchor back and accepts its proofs.
            val restarted = proofs()
            assertTrue(restarted.enrolled)
            assertNull(restarted.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(restarted, key)}}"""))
        }

    @Test
    fun rotation_without_a_proof_under_the_current_anchor_is_refused() =
        runTest {
            val p = proofs()
            val first = keyPair()
            enrolled(p, first)
            // The passphrase alone does not replace an anchor.
            assertEquals("presence_required", error(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))))
            // Nor does a proof under another key.
            assertEquals("presence_invalid", error(p.enroll(enrollRequest(p, keyPair(), current = keyPair()))))
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(p, first)}}"""), "the first anchor still stands")
        }

    @Test
    fun rotation_with_a_proof_under_the_current_anchor_replaces_it() =
        runTest {
            val p = proofs()
            val first = keyPair()
            val second = keyPair()
            enrolled(p, first)
            assertEquals("true", obj(p.enroll(enrollRequest(p, second, current = first)))["rotated"]?.jsonPrimitive?.content)
            assertEquals("presence_invalid", error(p.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(p, first)}}""")))
            assertNull(p.gate("auth.logout", """{"verb":"auth.logout","presence":${proof(p, second)}}"""))
        }

    @Test
    fun a_corrupt_anchor_file_is_no_anchor() {
        Files.writeString(dir.resolve(PresenceProofs.ANCHOR_FILE), "not a key\n")
        val p = proofs()
        assertFalse(p.enrolled)
        assertEquals("presence_required", error(p.gate("auth.logout", """{"verb":"auth.logout"}""")))
    }

    // ── the capability ─────────────────────────────────────────────────────────────────────────

    @Test
    fun the_capability_is_advertised_only_once_an_anchor_exists() =
        runTest {
            val p = proofs(PresencePolicy.DESTRUCTIVE)
            assertEquals("""["mount"]""", p.withCapability("""["mount"]"""))
            assertEquals("[]", p.withCapability("[]"))
            enrolled(p, keyPair())
            assertEquals("""["mount","user-presence:v1"]""", p.withCapability("""["mount"]"""))
            assertEquals("""["user-presence:v1"]""", p.withCapability("[]"))
        }

    @Test
    fun the_anchor_file_is_refused_when_it_cannot_be_made_owner_only() =
        runTest {
            assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"))
            val p =
                PresenceProofs(
                    dir.resolve(PresenceProofs.ANCHOR_FILE), "p1", PresencePolicy.DESTRUCTIVE, { true },
                    failureDelayMs = 0, grantProblem = { "group-readable" },
                )
            assertEquals("anchor_write_failed", error(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))))
            assertFalse(p.enrolled)
        }

    /** #1161: the message of a failed write can name a file, so it stands on the DEBUG line only. */
    @Test
    fun an_anchor_that_cannot_be_written_is_logged_by_class_its_message_at_debug() =
        runTest {
            val logger = LoggerFactory.getLogger(PresenceProofs::class.java) as Logger
            val appender = ListAppender<ILoggingEvent>().also { it.start() }
            val oldLevel = logger.level
            logger.level = Level.DEBUG
            logger.addAppender(appender)
            try {
                val p =
                    PresenceProofs(
                        dir.resolve(PresenceProofs.ANCHOR_FILE), "p1", PresencePolicy.DESTRUCTIVE, { true },
                        failureDelayMs = 0, grantProblem = { "wide-open" },
                    )
                assertEquals("anchor_write_failed", error(p.enroll(enrollRequest(p, keyPair(), passphrase = passphrase))))
            } finally {
                logger.detachAppender(appender)
                logger.level = oldLevel
            }
            val lines = appender.list.filter { "anchor cannot be written" in it.formattedMessage }
            assertEquals(
                "presence: the anchor cannot be written: IOException: (at DEBUG)",
                lines.single { it.level == Level.WARN }.formattedMessage,
            )
            assertTrue("wide-open" in lines.single { it.level == Level.DEBUG }.formattedMessage)
        }
}
