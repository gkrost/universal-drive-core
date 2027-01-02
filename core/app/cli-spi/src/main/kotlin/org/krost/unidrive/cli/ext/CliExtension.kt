package org.krost.unidrive.cli.ext

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.sync.SyncConfig
import java.nio.file.Path

/** Marks a type as part of the public extension contract; extensions may depend only on annotated types. */
@Target(
    AnnotationTarget.CLASS,
    AnnotationTarget.ANNOTATION_CLASS,
    AnnotationTarget.FUNCTION,
    AnnotationTarget.PROPERTY,
)
@Retention(AnnotationRetention.BINARY)
annotation class PublicApi

/**
 * Entry point for out-of-tree CLI extensions, discovered via `java.util.ServiceLoader` and cached for the JVM lifetime.
 * Keep the no-arg constructor empty and do setup in [register]. Additive-only within v1.
 */
@PublicApi
interface CliExtension {
    /** Human-readable id used in logs and conflict errors. */
    val id: String

    /** Called once at CLI startup. Must not throw (the loader catches throwables but logs them to stderr). */
    fun register(registrar: CliExtensionRegistrar)
}

@PublicApi
interface CliExtensionRegistrar {
    /**
     * Attach a picocli command object under [parentCommandName] (a top-level command, or `""` for root).
     * Throws [IllegalStateException] if the parent is unknown or the command name collides.
     */
    fun addSubcommand(
        parentCommandName: String,
        command: Any,
    )

    val services: CliServices
}

/** Narrow, read-only facade over CLI state for extensions. */
@PublicApi
interface CliServices {
    fun resolveProfile(name: String): ProfileView

    fun createProvider(profileName: String): CloudProvider

    fun loadSyncConfig(profileName: String): SyncConfig

    fun configBaseDir(): Path

    fun isProviderAuthenticated(profileName: String): Boolean

    fun listProfileNames(): List<String>

    /** Global `-p/--profile` selection from the root command, or null if omitted. */
    fun resolvedGlobalProfile(): String?

    val unidriveVersion: String

    /** Terminal formatting helper; honours `NO_COLOR` and non-TTY environments. */
    val formatter: Formatter
}

@PublicApi
data class ProfileView(
    val name: String,
    val type: String,
    val rawEndpoint: String?,
    val rawHost: String?,
    val rawUrl: String?,
)

/** Colour-aware terminal text formatting. */
@PublicApi
interface Formatter {
    fun bold(s: String): String

    fun dim(s: String): String

    fun underline(s: String): String
}
