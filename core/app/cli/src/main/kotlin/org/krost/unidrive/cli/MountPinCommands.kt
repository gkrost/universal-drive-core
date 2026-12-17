package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.clearAllPinned
import java.nio.file.Files

/**
 * gkrost/universal-drive-core#1450 B2: `pin` and `unpin` on a mount profile. `pin` asks the profile's daemon
 * (`hydration.pin`, owner token), starting it first when none runs, as `get` and `free` do: the daemon stores the rule,
 * sets `is_pinned` on what it matches and downloads it at once ([MountPins]). A pin past the cache budget still pins;
 * the CLI warns with the budget and the overshoot. `unpin` asks the running daemon (`hydration.unpin`); with no daemon it
 * removes the rule under the profile lock (owner decision 2026-12-14, D4), so a stale rule can go before a start makes
 * it live, and the next start clears the rows it pinned. A profile another process holds is refused.
 */
internal fun mountPin(
    main: Main,
    pattern: String,
): Int {
    val mount = MountHydration(main, "pin")
    mount.startDaemon()?.let { return it }
    return when (val r = mount.ask(MountPins.PIN, pattern, PIN_REPLY_TIMEOUT_MS, member = "pattern")) {
        is MountHydration.Answer.Ok -> {
            println("Pinned: $pattern (${r.json.number("pinned")} file(s); downloading what is not here yet)")
            if (r.json.number("pinned") == 0L && pattern.none { it in "*?[" }) {
                println("Note: '$pattern' matches no file; a rule names files. To pin the files of a folder, use '$pattern/**'.")
            }
            r.json.number("over_by_bytes")?.let { over -> budgetLine(r.json.number("pinned_bytes") ?: 0, over, r.json.number("budget_bytes") ?: 0) }
            0
        }
        is MountHydration.Answer.Refused -> patternRefusal("pin", pattern, r) ?: mount.refusal(r, pattern)
        is MountHydration.Answer.Stop -> r.exit
    }
}

/**
 * #1548: `pin` without a pattern lists the stored rules, a negated rule as `!<pattern>`, in stored order — the text
 * form of the daemon's start log ([MountPins]). It serves every profile `pin <pattern>` serves: a mount profile's
 * rules and a mirror profile's, which the rule form stores in the same state.db. With or without a daemon, read-only
 * beside it: the same read-only open [pinningRule] does for `free`'s refusal, so no profile lock is taken and no
 * daemon is started. A profile without a mode is refused as the verb with a pattern refuses it ([mountRouteOrMirror]).
 */
internal fun Main.mountPinListing(): Int {
    val profile = resolveCurrentProfile()
    if (profile.mode != ProfileMode.MOUNT) requireProfileMode(profile, ProfileMode.MIRROR, "pin")
    val file = providerConfigDir().resolve("state.db")
    val db = if (Files.exists(file)) runCatching { StateDatabase(file, readOnly = true).also { it.initialize() } }.getOrNull() else null
    try {
        val rules = db?.getPinRules().orEmpty()
        if (rules.isEmpty()) {
            println("No pin rules stored for this profile.")
            return 0
        }
        for ((pattern, pinned) in rules) println(if (pinned) pattern else "!$pattern")
        return 0
    } finally {
        db?.close()
    }
}

internal fun mountUnpin(
    main: Main,
    pattern: String,
): Int {
    val profile = main.resolveCurrentProfile().name
    val profileDir = main.providerConfigDir()
    return when (ProfileRemover.holderOf(profileDir, IpcServer.defaultSocketPath(profile))) {
        ProfileRemover.Holder.DAEMON -> {
            val mount = MountHydration(main, "unpin")
            when (val r = mount.ask(MountPins.UNPIN, pattern, PIN_REPLY_TIMEOUT_MS, member = "pattern")) {
                is MountHydration.Answer.Ok -> 0.also { println("Unpinned: $pattern (${r.json.number("unpinned")} file(s) no longer pinned)") }
                is MountHydration.Answer.Refused -> patternRefusal("unpin", pattern, r) ?: mount.refusal(r, pattern)
                is MountHydration.Answer.Stop -> r.exit
            }
        }
        ProfileRemover.Holder.NONE -> unpinStopped(main, pattern)
        ProfileRemover.Holder.OTHER ->
            1.also { System.err.println("unpin: profile '$profile' is in use by another process; nothing was changed.") }
    }
}

// D4: no daemon runs, so nothing else writes state.db; the rule goes under the profile lock.
private fun unpinStopped(
    main: Main,
    pattern: String,
): Int {
    val dbPath = main.providerConfigDir().resolve("state.db")
    if (!Files.exists(dbPath)) return 1.also { System.err.println("No pin rule: $pattern") }
    val lock = main.acquireProfileLock()
    try {
        val db = StateDatabase(dbPath)
        db.initialize()
        try {
            if (db.getPinRules().none { it.first == pattern }) return 1.also { System.err.println("No pin rule: $pattern") }
            db.removePinRule(pattern)
            // The last rule gone: no row stays pinned. Otherwise the next daemon start applies the rules that are left.
            if (db.getPinRules().isEmpty()) db.clearAllPinned()
            println("Unpinned: $pattern (the daemon applies the rules that are left when it starts)")
            return 0
        } finally {
            db.close()
        }
    } finally {
        lock.unlock()
    }
}

// A positive budget exceeded is a warning (the owner's "warn, keep pinning"). A budget of 0 in the reply is a profile without a
// content cache (hydration_cache_max_bytes below 0, the default): every pinned byte is over it, which is a note, not a warning.
private fun budgetLine(
    pinnedBytes: Long,
    over: Long,
    budget: Long,
) {
    val need = CliProgressReporter.formatSize(pinnedBytes)
    if (budget == 0L) {
        println("Note: this profile keeps no content cache; the pinned files ($need) are kept anyway.")
    } else {
        System.err.println(
            "pin: the pinned files need $need, ${CliProgressReporter.formatSize(over)} over the cache budget of " +
                "${CliProgressReporter.formatSize(budget)}; they are kept anyway. Raise hydration_cache_max_bytes, or unpin something.",
        )
    }
}

/**
 * The pin rule that keeps [path] (#1450), or null: read from the profile's state.db read-only, as `ls` reads it beside a
 * running daemon. `free` refuses a pinned file, which the daemon would only download again.
 */
internal fun pinningRule(
    main: Main,
    path: String,
): String? {
    val file = main.providerConfigDir().resolve("state.db")
    if (!Files.exists(file)) return null
    val db = runCatching { StateDatabase(file, readOnly = true).also { it.initialize() } }.getOrNull() ?: return null
    return try {
        db.getPinRules().firstOrNull { (p, _) -> org.krost.unidrive.sync.Reconciler.matchesGlob(path, p) }?.takeIf { it.second }?.first
    } finally {
        db.close()
    }
}

private fun patternRefusal(
    verb: String,
    pattern: String,
    r: MountHydration.Answer.Refused,
): Int? =
    when (r.token) {
        "no_such_rule" -> 1.also { System.err.println("No pin rule: $pattern") }
        "invalid_pattern" -> 1.also { System.err.println("$verb: '$pattern' is not a pattern the daemon can read; nothing was changed.") }
        else -> null
    }

private fun kotlinx.serialization.json.JsonObject.number(key: String): Long? = (this[key] as? JsonPrimitive)?.takeUnless { it.isString }?.content?.toLongOrNull()

// A pin answers once the rule is stored and the rows are marked; the downloads run on in the daemon.
private const val PIN_REPLY_TIMEOUT_MS = 120_000L
