package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import org.krost.unidrive.engine.RemoteErrors

/** What [FolderPairing] asks the provider. */
internal class CloudFolderSource(
    private val provider: CloudProvider,
) : FolderPairing.Cloud {
    override suspend fun listRoot(): List<CloudItem> = provider.listChildren("/")

    override suspend fun find(path: String): CloudItem? =
        try {
            provider.getMetadata(path)
        } catch (e: ProviderException) {
            if (RemoteErrors.isNotFound(e)) null else throw e
        }
}
