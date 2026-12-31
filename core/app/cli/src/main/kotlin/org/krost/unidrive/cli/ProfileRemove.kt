package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProcessLock
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.Vault
import org.krost.unidrive.sync.isValidProfileName
import org.krost.unidrive.sync.removeProfileSection
import org.krost.unidrive.sync.setDefaultProfile
import java.io.IOException
import java.net.UnixDomainSocketAddress
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/** Test seams. */
internal object ProfileRemoveHooks {
    var socketPath: (String) -> Path = { IpcServer.defaultSocketPath(it) }

    /** Whether a FUSE mount is live on this socket's daemon. */
    var liveMount: (Path) -> Boolean = { StaleMountDetector.hasLiveMountForSocket(it.toString()) }

    /** True once the daemon accepted; throws a missing presence proof. */
    var requestShutdown: (IpcEndpoint) -> Boolean = { endpoint ->
        when (val reply = requestDaemonShutdownReply(endpoint)) {
            is ShutdownReply.NoProof -> throw reply.error
            else -> reply == ShutdownReply.Accepted
        }
    }

    /** `--stop`'s wait. */
    var stopWaitMs: Long = 15_000

    /** Where the pending-upload gate looks for a mount profile's files. */
    var cacheRoot: () -> Path = { SyncEngine.defaultHydrationCacheRoot() }

    /** Between the pending check and the profile lock: the window a daemon can start in. */
    var afterPendingCheck: () -> Unit = {}

    /** The argument allows a console prompt; `--json` passes false. */
    var vaultSources: (interactive: Boolean) -> PassphraseSources = { interactive ->
        if (interactive) PassphraseSources() else PassphraseSources(consolePresent = { false })
    }
}

/** `--force-mount` and the presence proof. */
internal class RemoveGuard(
    val forceMount: Boolean = false,
    val authorize: () -> Unit = {},
)

/**
 * The safe `profile remove` (console and `--json`). Refuses while the profile is held, never starts a daemon
 * (`--stop` asks a running one to shut down) and refuses pending uploads without the override. Never deletes
 * the local sync or mount root, even inside the profile folder. Nothing returned or thrown carries a secret.
 */
internal object ProfileRemover {
    /** Who holds a profile; shared by `logout`. */
    internal enum class Holder { NONE, DAEMON, OTHER }

    class Result(
        val json: JsonObject,
        val profileDir: Path,
        val deletedProfileDir: Boolean,
        val vaultEntryRemoved: Boolean = false,
        /** Why the vault entry stays and how to drop it; null when there was nothing to keep. */
        val vaultWarning: String? = null,
        /** [hydration, ignore rules], null where none; kept for edits that never reached the cloud, or by `--keep-data`. */
        val keptCaches: List<Path?> = emptyList(),
        val cachesRemoved: Boolean = false,
        /** The new default_profile when the removed one was the default. */
        val newDefault: String? = null,
    )

    /** Throws [LifecycleError] naming why it cannot be read. */
    private fun readConfig(configDir: Path): Pair<String, org.krost.unidrive.sync.RawSyncConfig> {
        val configPath = configDir.resolve("config.toml")
        if (!Files.exists(configPath)) throw LifecycleError("config_not_found", "no config.toml in $configDir")
        val content = Files.readString(configPath)
        val raw =
            try {
                SyncConfig.parseRaw(content, configPath.toString())
            } catch (_: Exception) {
                // The parser's message can quote a line holding a credential.
                throw LifecycleError("config_invalid", "config.toml could not be parsed")
            }
        return content to raw
    }

    private fun lookup(
        raw: org.krost.unidrive.sync.RawSyncConfig,
        name: String,
    ): org.krost.unidrive.sync.RawProvider {
        if (!isValidProfileName(name)) throw LifecycleError("invalid_profile_name", "'$name' is not a valid profile name")
        return raw.providers[name] ?: throw LifecycleError("profile_not_found", "profile '$name' is not configured")
    }

    /** A daemon is tolerated only when [stop] will deal with it. */
    private fun refuseIfHeld(
        holder: Holder,
        name: String,
        stop: Boolean,
    ) {
        if (holder == Holder.OTHER) {
            throw LifecycleError("profile_in_use", "profile '$name' is in use by another Universal Drive process; stop it first")
        }
        if (holder == Holder.DAEMON && !stop) {
            throw LifecycleError("daemon_running", "a daemon is running for profile '$name'; stop it first, or run again with --stop")
        }
    }

    /**
     * Refuses pending uploads ([PendingGate], the rule of `uploads.pending`; failed ones alone do not block) or an
     * unreadable state.db; shared with `logout`. Rows whose file is gone are dropped only with [lockHeld]: without
     * the lock a daemon could write that file, and the row would be a new pending upload.
     */
    internal fun refuseIfUploadsPending(
        profileDir: Path,
        name: String,
        lockHeld: Boolean = true,
    ) {
        val stateDb = profileDir.resolve("state.db")
        if (!Files.exists(stateDb)) return
        val split =
            PendingGate.split(stateDb, profileDir.parent, name)
                ?: throw LifecycleError("state_unreadable", "the state of profile '$name' could not be read; nothing was removed")
        ProfileRemoveHooks.afterPendingCheck()
        if (lockHeld) PendingGate.dropGone(stateDb, split.gone, name)
        val pending = split.waiting.size
        val failed = split.waiting.count { it.lastErrorAt != null }
        if (pending - failed > 0) {
            throw LifecycleError(
                "uploads_pending",
                "profile '$name' still has uploads that never reached the cloud ($pending pending, $failed of them failed); " +
                    "let them finish, or run again with --force-pending",
                details =
                    buildJsonObject {
                        put("pending", pending)
                        put("failed", failed)
                        put("paths", JsonArray(split.detailPaths().map { JsonPrimitive(it) }))
                    },
            )
        }
    }

    // Stopping would orphan a live FUSE mount.
    private fun refuseIfMountLive(
        socket: Path,
        name: String,
        forceMount: Boolean,
    ) {
        if (forceMount || !ProfileRemoveHooks.liveMount(socket)) return
        throw LifecycleError(
            "mount_live",
            "a FUSE mount served by the daemon of profile '$name' is still live; stopping it would orphan the mount " +
                "(reads then fail with EIO/ENOENT). Unmount it first, or run again with --force-mount",
        )
    }

    /** Never kills the daemon. */
    private fun stopDaemon(
        profileDir: Path,
        socket: Path,
        name: String,
    ) {
        val accepted = ProfileRemoveHooks.requestShutdown(IpcEndpoint(socket, profileDir, name))
        if (!accepted) {
            throw LifecycleError("daemon_stop_failed", "the daemon of profile '$name' did not accept the stop request; nothing was removed")
        }
        val deadline = System.currentTimeMillis() + ProfileRemoveHooks.stopWaitMs
        while (holderOf(profileDir, socket) != Holder.NONE) {
            if (System.currentTimeMillis() >= deadline) {
                throw LifecycleError(
                    "daemon_stop_failed",
                    "the daemon of profile '$name' did not stop within ${ProfileRemoveHooks.stopWaitMs / 1000} s; nothing was removed",
                )
            }
            Thread.sleep(100)
        }
    }

    internal fun holderOf(
        profileDir: Path,
        socket: Path,
    ): Holder {
        val lock = ProcessLock(profileDir.resolve(".lock"))
        // Read-only: stamps no PID; null = held.
        val hold = lock.tryHoldReadOnly()
        if (hold == null) {
            return if (lock.readLiveHolderInfo()?.mode == ProcessLock.Mode.DAEMON) Holder.DAEMON else Holder.OTHER
        }
        hold.close()
        return if (socketAnswers(socket)) Holder.DAEMON else Holder.NONE
    }

    /** Sends nothing, so no daemon is disturbed. */
    private fun socketAnswers(socket: Path): Boolean {
        if (!Files.exists(socket)) return false
        return try {
            SocketChannel.open(UnixDomainSocketAddress.of(socket)).close()
            true
        } catch (_: IOException) {
            false
        }
    }

    /** [confirm] is asked after all checks and before any stop or delete; false returns null. */
    @Suppress("LongParameterList")
    fun remove(
        configDir: Path,
        name: String,
        keepData: Boolean,
        stop: Boolean,
        forcePending: Boolean = false,
        interactive: Boolean = false,
        guard: RemoveGuard = RemoveGuard(),
        confirm: () -> Boolean = { true },
    ): Result? {
        val configPath = configDir.resolve("config.toml")
        val (_, raw) = readConfig(configDir)
        lookup(raw, name)
        val profileDir = configDir.resolve(name)
        val socket = ProfileRemoveHooks.socketPath(name)

        val holder = holderOf(profileDir, socket)
        refuseIfHeld(holder, name, stop)
        if (stop && holder == Holder.DAEMON) refuseIfMountLive(socket, name, guard.forceMount)
        if (holder == Holder.NONE && !forcePending) refuseIfUploadsPending(profileDir, name, lockHeld = false)
        if (!confirm()) return null
        guard.authorize()

        // Before any lock: the console form may prompt.
        val vault = Vault(configDir.resolve("vault.enc"))
        val vaultPassphrase = vaultPassphraseFor(vault, configDir, raw, interactive)

        var daemonStopped = false
        if (holderOf(profileDir, socket) == Holder.DAEMON) {
            stopDaemon(profileDir, socket, name)
            daemonStopped = true
        }

        // A racing start is now refused by our lock.
        val guard = ProcessLock(profileDir.resolve(".lock"))
        val dirExists = Files.isDirectory(profileDir)
        val guarded = dirExists && guard.tryLock(ProcessLock.Mode.SYNC)
        if (dirExists && !guarded) {
            throw LifecycleError("profile_in_use", "profile '$name' was taken by another Universal Drive process; nothing was removed")
        }

        val warnings = mutableListOf<String>()
        var credentialsRemoved = false
        var credentialsKept = false
        var tokensRemoved = false
        var socketRemoved = false
        var removedMode: String? = null
        var syncRoot = ""
        var wasDefault = false
        var newDefault: String? = null
        var cachesRemoved = false
        var keptCaches: List<Path?> = emptyList()
        var vaultDrop = VaultDrop(removed = false, kept = false, warning = null)
        try {
            // Under the lock, so this look may delete rows.
            if (guarded && holder == Holder.NONE && !forcePending) refuseIfUploadsPending(profileDir, name)
            ConfigFileTransaction.withLock(configPath) {
                val (content, latestRaw) = readConfig(configDir)
                val latestProvider = lookup(latestRaw, name)
                syncRoot = localRootOf(name, latestRaw, latestProvider).toString()
                wasDefault = latestRaw.general.default_profile == name
                removedMode = latestProvider.mode
                // Decided before anything is deleted: the cache may hold the only copy of unsent edits.
                val cacheHoldsEdits = cacheHoldsUnsentEdits(profileDir, configDir, name)
                var newText = removeProfileSection(content.lines(), name).joinToString("\n")
                if (wasDefault) {
                    newDefault = (latestRaw.providers.keys - name).singleOrNull()
                    newText = setDefaultProfile(newText, newDefault)
                }
                try {
                    ConfigFileTransaction.writeAtomically(configPath, newText)
                } catch (e: IOException) {
                    throw LifecycleError("config_write_failed", "config.toml could not be written: ${e.javaClass.simpleName}; nothing was removed", e)
                }
                // Under the config lock, as `vault encrypt` writes the vault.
                vaultDrop = dropVaultEntry(vault, vaultPassphrase, name)
                vaultDrop.warning?.let { warnings += it }

                // Tokens and socket of a gone daemon: removed also with --keep-data.
                val cacheResult = removeCaches(name, syncRoot, cacheHoldsEdits, keepData, warnings)
                cachesRemoved = cacheResult.removed
                keptCaches = cacheResult.kept
                tokensRemoved = removeIpcTokens(profileDir, warnings)
                socketRemoved = removeSocket(socket, warnings)

                val present = StoragePermissions.SIGN_OUT_FILES.filter { Files.exists(profileDir.resolve(it), LinkOption.NOFOLLOW_LINKS) }
                if (keepData) {
                    credentialsKept = present.isNotEmpty()
                } else {
                    for (file in present) if (ProfilePurge.deleteQuietly(profileDir.resolve(file), warnings)) credentialsRemoved = true
                    credentialsKept = present.any { Files.exists(profileDir.resolve(it), LinkOption.NOFOLLOW_LINKS) }
                    if (dirExists) ProfilePurge.purge(profileDir, ProfilePurge.ProtectedRoot.of(syncRoot), warnings, isTop = true)
                }
            }
        } finally {
            if (guarded) guard.unlock()
        }
        if (!keepData) deleteEmptiedProfileDir(profileDir, warnings)
        val profileDirGone = dirExists && !Files.exists(profileDir)
        val stateRemoved = dirExists && !keepData && warnings.none { it.startsWith("state: ") }
        val json =
            RemovalFacts(
                name, removedMode, daemonStopped, wasDefault, if (wasDefault) newDefault else raw.general.default_profile,
                RemovedFlags(stateRemoved, credentialsRemoved, tokensRemoved, socketRemoved, cachesRemoved),
                KeptFlags(syncRoot, Files.isDirectory(profileDir), credentialsKept, keptCaches),
                vaultDrop, warnings,
            ).toJson()
        return Result(json, profileDir, profileDirGone, vaultDrop.removed, vaultDrop.warning, keptCaches, cachesRemoved, newDefault.takeIf { wasDefault })
    }
}

private class RemovedFlags(
    val stateFolder: Boolean,
    val credentials: Boolean,
    val ipcTokens: Boolean,
    val socket: Boolean,
    val caches: Boolean,
)

private class KeptFlags(
    val syncRoot: String,
    val stateFolder: Boolean,
    val credentials: Boolean,
    val caches: List<Path?>,
)

/** The one JSON object of both forms. */
private class RemovalFacts(
    val name: String,
    val mode: String?,
    val daemonStopped: Boolean,
    val wasDefault: Boolean,
    val defaultProfile: String?,
    val removed: RemovedFlags,
    val kept: KeptFlags,
    val vaultDrop: VaultDrop,
    val warnings: List<String>,
) {
    fun toJson(): JsonObject =
        buildJsonObject {
            put("ok", true)
            put("profile", name)
            put("mode", mode)
            put("daemon_stopped", daemonStopped)
            put("was_default_profile", wasDefault)
            put("default_profile", defaultProfile)
            put(
                "removed",
                buildJsonObject {
                    put("config_section", true)
                    put("state_folder", removed.stateFolder)
                    put("credentials", removed.credentials)
                    put("ipc_tokens", removed.ipcTokens)
                    put("socket", removed.socket)
                    put("vault_entry", vaultDrop.removed)
                    put("caches", removed.caches)
                },
            )
            put(
                "kept",
                buildJsonObject {
                    // The local root is never touched.
                    put("sync_root", kept.syncRoot)
                    put("state_folder", kept.stateFolder)
                    put("credentials", kept.credentials)
                    // The vault may still hold the profile's entry.
                    put("vault_entry", vaultDrop.kept)
                    // OS secret-store credentials are not touched.
                    put("secret_store", "not touched")
                    // The kept hydration cache.
                    put("hydration_cache", kept.caches.getOrNull(0)?.toString())
                    put("ignore_rules_cache", kept.caches.getOrNull(1)?.toString())
                },
            )
            put("warnings", JsonArray(warnings.map { JsonPrimitive(it) }))
        }
}

/** state.db has rows waiting for upload ([PendingGate]); an unreadable one counts as yes. */
private fun cacheHoldsUnsentEdits(
    profileDir: Path,
    configDir: Path,
    name: String,
): Boolean {
    val stateDb = profileDir.resolve("state.db")
    if (!Files.exists(stateDb)) return false
    val split = PendingGate.split(stateDb, configDir, name) ?: return true
    return split.waiting.isNotEmpty()
}

private class CacheResult(
    val removed: Boolean,
    val kept: List<Path?>,
)

/**
 * Deletes the hydration and ignore-rules caches, never following links. With [holdsEdits] both stay (the
 * rule-file cache holds pending copies too). A failed delete is a warning.
 */
private fun removeCaches(
    name: String,
    syncRoot: String,
    holdsEdits: Boolean,
    keepData: Boolean,
    warnings: MutableList<String>,
): CacheResult {
    val cacheRoot = ProfileRemoveHooks.cacheRoot()
    val hydration = SyncEngine.hydrationCacheRoot(cacheRoot, name)
    val rules = SyncEngine.ignoreRuleFilesRoot(cacheRoot, name)
    if (holdsEdits || keepData) {
        // With --keep-data the kept state.db still points at the cache.
        val kept = listOf(hydration, rules).map { dir -> dir.takeIf { Files.exists(it, LinkOption.NOFOLLOW_LINKS) } }
        if (kept.all { it == null }) return CacheResult(false, emptyList())
        val why = if (holdsEdits) "the hydration cache holds edits that never reached the cloud" else "--keep-data keeps the state.db that points at them"
        warnings += "cache: kept ${kept.filterNotNull().joinToString(" and ")}, $why"
        return CacheResult(false, kept)
    }
    var removed = false
    for (dir in listOf(hydration, rules)) {
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) continue
        val local = mutableListOf<String>()
        if (ProfilePurge.purge(dir, ProfilePurge.ProtectedRoot.of(syncRoot), local)) removed = true
        warnings += local.map { "cache: ${it.removePrefix("state: ")} (in $dir)" }
    }
    return CacheResult(removed, emptyList())
}

/** Dropped, or kept with the reason and the remedy. */
private class VaultDrop(
    val removed: Boolean,
    val kept: Boolean,
    val warning: String?,
)

/**
 * The vault holds fields cut from the profile's section, so the entry goes with it, also with `--keep-data`. An
 * unopenable vault is left, naming the reason and `vault forget`, never a secret.
 */
private fun dropVaultEntry(
    vault: Vault,
    resolution: PassphraseResolution?,
    name: String,
): VaultDrop {
    if (resolution == null) return VaultDrop(removed = false, kept = false, warning = null)
    val reason =
        when (resolution) {
            is PassphraseResolution.Refused -> "the vault is locked: ${resolution.detail}"
            is PassphraseResolution.Secret ->
                try {
                    var stale: String? = null
                    val removed = forgetVaultEntry(vault, resolution.chars, name) { stale = "vault: $VAULT_STALE_MARKER_WARNING" }
                    return VaultDrop(removed = removed, kept = false, warning = stale)
                } catch (_: javax.crypto.AEADBadTagException) {
                    "wrong vault passphrase"
                } catch (e: java.security.GeneralSecurityException) {
                    "the vault could not be decrypted (${e.javaClass.simpleName})"
                } catch (e: IOException) {
                    "the vault could not be read or written (${e.javaClass.simpleName})"
                } catch (e: kotlin.coroutines.cancellation.CancellationException) {
                    throw e
                } catch (e: IllegalStateException) {
                    // Too short to be a vault.
                    "the vault is damaged (${e.javaClass.simpleName})"
                } catch (e: IllegalArgumentException) {
                    // Decrypted, but not the vault's JSON.
                    "the vault is damaged (${e.javaClass.simpleName})"
                } finally {
                    resolution.chars.fill('\u0000')
                }
        }
    return VaultDrop(
        removed = false,
        kept = true,
        warning = "vault: the vault entry of profile '$name' could not be dropped ($reason); " +
            "drop it later with `unidrive vault forget $name`",
    )
}

/** As the engine resolves it (`~`, `[general] sync_root`); also for an unknown type, whose root needs the same protection. */
internal fun localRootOf(
    name: String,
    raw: org.krost.unidrive.sync.RawSyncConfig,
    provider: org.krost.unidrive.sync.RawProvider,
): Path =
    try {
        SyncConfig.resolveProfile(name, raw).syncRoot
    } catch (_: IllegalArgumentException) {
        val home = System.getenv("HOME") ?: System.getProperty("user.home")
        (provider.sync_root ?: raw.general.sync_root)
            ?.let { if (it.startsWith("~")) Path.of(home, it.substring(1)) else Path.of(it) }
            ?.toAbsolutePath()
            ?.normalize()
            ?: SyncConfig.defaultSyncRoot(provider.type ?: name)
    }

/** null without a vault; prompts only when [interactive]. */
private fun vaultPassphraseFor(
    vault: Vault,
    configDir: Path,
    raw: org.krost.unidrive.sync.RawSyncConfig,
    interactive: Boolean,
): PassphraseResolution? =
    if (!vault.exists()) {
        null
    } else {
        resolvePassphrase(
            secret = PassphraseSecret.VAULT,
            configDir = configDir,
            helperConfig = raw.general.unlock_helper,
            prompt = "Vault passphrase: ",
            sources = ProfileRemoveHooks.vaultSources(interactive),
        )
    }

/** True when one was there. */
private fun removeIpcTokens(
    profileDir: Path,
    warnings: MutableList<String>,
): Boolean {
    var removed = false
    for (scope in IpcAuth.Scope.entries) {
        if (ProfilePurge.deleteQuietly(IpcAuth.tokenFile(profileDir, scope), warnings)) removed = true
    }
    return removed
}

/** With its `.meta`. */
private fun removeSocket(
    socket: Path,
    warnings: MutableList<String>,
): Boolean {
    val removed = ProfilePurge.deleteQuietly(socket, warnings)
    ProfilePurge.deleteQuietly(socket.resolveSibling("${socket.fileName}.meta"), warnings)
    return removed
}

/** Once purged and unlocked. */
private fun deleteEmptiedProfileDir(
    profileDir: Path,
    warnings: MutableList<String>,
) {
    if (!Files.isDirectory(profileDir)) return
    ProfilePurge.deleteQuietly(profileDir.resolve(".lock"), warnings)
    ProfilePurge.deleteQuietly(profileDir.resolve(".lock.pid"), warnings)
    // Fails quietly while something remains inside.
    runCatching { Files.deleteIfExists(profileDir) }
}
