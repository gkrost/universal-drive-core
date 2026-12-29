package org.krost.unidrive.onedrive

import org.krost.unidrive.SkippedEntries
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.onedrive.model.DriveItem
import org.slf4j.Logger
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

internal class OneDriveListing(
    private val log: Logger,
) {
    private val vaultSkips = AtomicLong()
    private val packageSkips = AtomicLong()
    private val loggedVault = AtomicBoolean()
    private val loggedPackageIds = ConcurrentHashMap.newKeySet<String>()

    fun skippedEntries(): SkippedEntries = SkippedEntries(vaultSkips.get(), packageSkips.get())

    fun visibleItem(item: DriveItem): DriveItem? {
        // The engine still needs tombstones for tracked items.
        if (item.deleted != null || item.removed != null) return item
        if (item.isRemoteItemOnly) {
            val remote = checkNotNull(item.remoteItem)
            // A shortcut to a OneNote notebook or another package has neither facet: a named skip, not a facetless item.
            if (remote.folder == null && remote.file == null) return skipPackage(item, "shortcut target")
            // Use the target's facets and keep the shortcut's own identity and placement.
            return item.copy(reportedSize = if (item.size == 0L) remote.size ?: item.reportedSize else item.size, folder = remote.folder, file = remote.file)
        }
        if (item.isPersonalVault) {
            vaultSkips.incrementAndGet()
            val name = item.name ?: "(unnamed)"
            if (loggedVault.compareAndSet(false, true)) {
                LogPath.info(log, "Skipping Personal Vault entry (protected): {}", LogPath.hashed(name))
            } else {
                log.debug("Skipping Personal Vault entry (protected): {}", name)
            }
            return null
        }
        val packageFacet = item.packageFacet ?: return item
        return skipPackage(item, packageFacet.type)
    }

    private fun skipPackage(
        item: DriveItem,
        packageType: String?,
    ): DriveItem? {
        packageSkips.incrementAndGet()
        val type = packageType ?: "unknown type"
        if (loggedPackageIds.add(item.id)) {
            log.info("Skipping OneDrive package {} ({}): not a file or a folder", item.id, type)
        } else {
            log.debug("Skipping OneDrive package {} ({})", item.id, type)
        }
        return null
    }
}
