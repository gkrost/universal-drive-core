package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.VersionPruneException
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.http.Priority
import org.krost.unidrive.io.formatSize
import org.krost.unidrive.versionsToPrune
import picocli.CommandLine.Command
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.ParameterException
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import picocli.CommandLine.Spec
import java.time.Duration
import java.time.Instant
import java.util.concurrent.Callable

// The provider's own versions of a file (#850), straight from the profile's provider like `trash --remote`.

internal fun printRemoteVersions(
    main: Main,
    path: String,
) {
    val versions = withRemoteVersionsProvider(main) { it.listVersions(path).orVersionsRefusal() }
    println("%-8s  %-20s  %-10s  %-20s  %s".format("", "Modified", "Size", "Author", "Id"))
    println("-".repeat(100))
    for (v in versions) {
        val size = v.size?.let(::formatSize) ?: "?"
        println("%-8s  %-20s  %-10s  %-20s  %s".format(if (v.current) "current" else "", v.modified?.let(::stamp) ?: "?", size, v.author ?: "", v.id))
    }
    println("\n${versions.size} version(s) of $path")
}

internal fun restoreRemoteVersion(
    main: Main,
    path: String,
    versionId: String,
    consent: (String) -> Unit,
): String =
    withRemoteVersionsProvider(main) { provider ->
        consent("Make version '$versionId' the current content of '$path'? The content it holds now is kept as a version where the provider keeps one.")
        CliPresence.proofFor(main.configBaseDir(), { main.resolveCurrentProfile().name }, VersionsRpcHandler.RESTORE, buildJsonObject {
            put("path", path)
            put("version_id", versionId)
        })
        when (val outcome = provider.restoreVersion(path, versionId).orVersionsRefusal()) {
            is VersionRestoreOutcome.Restored -> "Restored version $versionId of $path."
            VersionRestoreOutcome.AlreadyCurrent -> throw LifecycleError("already_current", "version '$versionId' is the content '$path' holds now; nothing changed")
            VersionRestoreOutcome.NotAVersion -> throw LifecycleError("not_a_version", "'$versionId' is no version of '$path'; see `versions list --remote $path`")
        }
    }

@Command(
    name = "prune",
    description = [
        "Move the provider's older versions of a file to the provider's trash (Internxt: the .unidrive-prev- archives of keep_overwritten).",
        "A dry run unless --apply: it lists what would go. Never deletes for good; the current content is never pruned.",
    ],
    mixinStandardHelpOptions = true,
)
class VersionsPruneCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: VersionsCommand

    @Spec
    lateinit var spec: CommandSpec

    @Parameters(index = "0", description = ["The file's path in the profile"])
    lateinit var path: String

    @Option(names = ["--keep"], description = ["Keep the newest N older versions, prune the rest"])
    var keep: Int? = null

    @Option(names = ["--older-than"], description = ["Prune the versions set aside more than this many days ago"])
    var olderThanDays: Long? = null

    @Option(names = ["--apply"], description = ["Move the selected versions to the provider's trash (without it: a dry run)"])
    var apply: Boolean = false

    @Option(names = ["--yes", "-y"], description = ["With --apply: skip the confirmation"])
    var yes: Boolean = false

    internal var console: () -> ((String) -> Boolean)? = { systemConsoleConfirm() }

    override fun call(): Int {
        if (keep == null && olderThanDays == null) throw ParameterException(spec.commandLine(), "versions prune needs --keep N, --older-than DAYS or both")
        if ((keep ?: 0) < 0 || (olderThanDays ?: 0) < 0) throw ParameterException(spec.commandLine(), "--keep and --older-than must be >= 0")
        val main = parent.parent
        val line =
            withRemoteVersionsProvider(main, prune = true) { provider ->
                val versions = provider.listVersions(path).orVersionsRefusal()
                val selected = versionsToPrune(versions, keep, olderThanDays?.let(Duration::ofDays), Instant.now())
                for (v in selected) println("${if (apply) "selected" else "would prune"}  ${v.archived?.let(::stamp) ?: v.modified?.let(::stamp) ?: "?"}  ${v.id}")
                if (!apply || selected.isEmpty()) return@withRemoteVersionsProvider "${selected.size} of ${versions.size - 1} older version(s) selected; dry run, nothing moved (pass --apply)."
                if (!yes) {
                    val confirm = console() ?: throw LifecycleError("confirmation_required", "pruning versions needs a confirmation: run this on a console, or pass --yes")
                    if (!confirm("Move ${selected.size} version(s) of '$path' to the provider's trash?")) throw LifecycleError("cancelled", "nothing was pruned")
                }
                val outcome =
                    try {
                        provider.pruneVersions(path, selected).orVersionsRefusal(Capability.RemoteVersionsPrune)
                    } catch (e: VersionPruneException) {
                        for (v in e.completed) println("pruned  ${v.id}")
                        println("FAILED  ${e.failed.id}")
                        for (v in e.unattempted) println("not attempted  ${v.id}")
                        throw LifecycleError(
                            "prune_incomplete",
                            "${e.completed.size} version(s) were moved to the provider's trash, then ${e.failed.id} failed (${e.cause?.message}); ${e.unattempted.size} were not attempted",
                            e,
                        )
                    }
                for (v in outcome.trashed) println("pruned  ${v.id}")
                "Moved ${outcome.trashed.size} version(s) to the provider's trash" + (if (outcome.skipped.isEmpty()) "." else "; ${outcome.skipped.size} were no longer versions of the file and were left alone.")
            }
        println(line)
        return 0
    }
}

private fun stamp(at: Instant): String = at.toString().substringBefore('.').replace('T', ' ').removeSuffix("Z")

@Suppress("TooGenericExceptionCaught") // every failure leaves as the lifecycle refusal it maps to, or unchanged
private fun <T> withRemoteVersionsProvider(
    main: Main,
    prune: Boolean = false,
    block: suspend (CloudProvider) -> T,
): T {
    val provider = main.createProvider()
    return try {
        runBlocking(Priority.Foreground) {
            provider.authenticateOrSignIn()
            requireVersions(provider, if (prune) Capability.RemoteVersionsPrune else Capability.RemoteVersions)
            block(provider)
        }
    } catch (e: Exception) {
        throw lifecycleOf(e)
    } finally {
        provider.close()
    }
}

private fun requireVersions(
    provider: CloudProvider,
    wanted: Capability,
) {
    if (wanted !in provider.capabilities()) throw versionsUnsupported(wanted)
}

private fun lifecycleOf(e: Exception): Exception =
    when (e) {
        is AuthenticationException -> LifecycleError("auth_required", "profile is not signed in; run `unidrive auth`", e)
        is RemoteItemNotFoundException -> LifecycleError("not_found", "no file at that path in the cloud: ${e.message}", e)
        is ProviderException ->
            LifecycleError(if (unreachableCause(e) != null) "network_error" else "remote_versions_failed", "the provider's versions could not be read or changed: ${e.message}", e)
        else -> e
    }

private fun versionsUnsupported(capability: Capability) =
    LifecycleError(
        "remote_versions_unsupported",
        if (capability == Capability.RemoteVersionsPrune) {
            "the provider of this profile keeps no versions that Universal Drive can prune"
        } else {
            "the provider of this profile keeps no versions of its files that Universal Drive can read (no remote-versions capability)"
        },
    )

private fun <T> CapabilityResult<T>.orVersionsRefusal(capability: Capability = Capability.RemoteVersions): T =
    when (this) {
        is CapabilityResult.Success -> value
        is CapabilityResult.Unsupported -> throw versionsUnsupported(capability)
    }
