package org.krost.unidrive.cli.ext.consumer

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.cli.ext.CliExtension
import org.krost.unidrive.cli.ext.CliExtensionRegistrar
import org.krost.unidrive.cli.ext.CliServices
import org.krost.unidrive.sync.ConfigValueException
import org.krost.unidrive.sync.IpcProgressReporter
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.SyncConfig
import picocli.CommandLine.Command

// Compiled by `compileConsumerKotlin` against :app:cli-spi alone (see build.gradle.kts). It touches every CliServices
// member, calls suspend methods on the provider, reads SyncConfig, registers a picocli command and names each type that
// SyncConfig's API reaches in a module of its own (`ProfileMode`, `ConfigValueException`, `IpcServer`), so a signature
// or an `api` line that stops reaching an extension fails the build.
@Command(name = "sample")
class SampleCommand : Runnable {
    override fun run() = Unit
}

class SampleExtension : CliExtension {
    override val id: String = "sample"

    fun modeOf(info: ProfileInfo): ProfileMode? = info.mode

    fun loadConfigOrNull(
        services: CliServices,
        profileName: String,
    ): SyncConfig? =
        try {
            services.loadSyncConfig(profileName)
        } catch (e: ConfigValueException) {
            null
        }

    fun reporter(
        server: IpcServer,
        profileName: String,
    ) = IpcProgressReporter(server, profileName)

    override fun register(registrar: CliExtensionRegistrar) {
        val services = registrar.services
        val profile = services.resolveProfile("p")
        val provider: CloudProvider = services.createProvider(profile.name)
        val config: SyncConfig = services.loadSyncConfig(profile.name)
        services.configBaseDir()
        services.isProviderAuthenticated(profile.name)
        services.listProfileNames()
        services.resolvedGlobalProfile()
        services.unidriveVersion
        services.formatter.bold(profile.type)
        runBlocking {
            provider.authenticate()
            provider.listChildren("/")
            provider.getMetadata("/")
            provider.logout()
        }
        check(config.syncRoot.toString().isNotEmpty())
        registrar.addSubcommand("", SampleCommand())
    }
}
