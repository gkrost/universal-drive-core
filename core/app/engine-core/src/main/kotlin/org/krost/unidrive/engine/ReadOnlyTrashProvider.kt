package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeleteRequest
import org.krost.unidrive.ProviderException
import org.krost.unidrive.TypedDeleteProvider
import java.nio.file.Path

/** A write was addressed to the trash namespace, which the engine never writes to. */
class TrashReadOnlyException(
    val path: String,
) : ProviderException("The trash is read-only: $path")

/** A write was addressed to the backups namespace, which the engine never writes to. */
class BackupsReadOnlyException(
    val path: String,
) : ProviderException("The backups are read-only: $path")

/** A write was addressed to a view (Recents, ...), which the engine never writes to. */
class ViewReadOnlyException(
    val path: String,
) : ProviderException("A view is read-only: $path")

/**
 * The last line of the read-only rule of the trash namespace ([TrashNamespace]), the backups namespace
 * ([BackupsNamespace]) and the views ([ViewNamespaces]): whichever part of the engine starts a write, an upload, a delete,
 * a move or a rename, or a folder, it does not reach the provider when it names a path in any of them, or an item that was
 * placed in the trash or the backups, or the key of a view or of an entry in one. Everything that only reads passes through untouched. A view path never names an item of the provider,
 * so nothing legitimate is refused by the views' half.
 *
 * The planner and the mount verbs refuse before they get here; this decorator is what makes "never" true for a call
 * site that was not thought of.
 */
// GHSA-2gr6: one override per write verb of the SPI, the upload twice (a file and a source); splitting them would hide the rule.
@Suppress("TooManyFunctions")
class ReadOnlyTrashProvider(
    private val inner: CloudProvider,
    private val trash: TrashNamespace,
    private val views: ViewNamespaces = ViewNamespaces.NONE,
    private val backups: BackupsNamespace = BackupsNamespace(),
) : CloudProvider by inner, TypedDeleteProvider {
    override fun newNameIssue(path: String): String? = inner.newNameIssue(path)

    override fun existingNameIssue(path: String): String? = inner.existingNameIssue(path)

    override val strictNameMode: Boolean? get() = inner.strictNameMode

    // A path in a namespace, then [remoteId] of an item placed in one (null names none): the first one that holds refuses.
    private fun refuse(
        path: String,
        remoteId: String? = null,
    ) {
        val refusal =
            when {
                trash.contains(path) -> TrashReadOnlyException(path)
                backups.contains(path) -> BackupsReadOnlyException(path)
                views.contains(path) -> ViewReadOnlyException(path)
                trash.holdsId(remoteId) -> TrashReadOnlyException(path)
                backups.holdsId(remoteId) -> BackupsReadOnlyException(path)
                views.holdsId(remoteId) -> ViewReadOnlyException(path)
                else -> null
            }
        if (refusal != null) throw refusal
    }

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        refuse(remotePath, existingRemoteId)
        return inner.upload(localPath, remotePath, existingRemoteId, ifMatchETag, onProgress)
    }

    // GHSA-2gr6: the source form goes through the same refusal; `by inner` alone would forward it unchecked.
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        refuse(remotePath, existingRemoteId)
        return inner.upload(source, remotePath, existingRemoteId, ifMatchETag, onProgress)
    }

    override suspend fun delete(
        remotePath: String,
        ifMatchETag: String?,
    ) {
        refuse(remotePath)
        inner.delete(remotePath, ifMatchETag)
    }

    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        refuse(remotePath, remoteId)
        inner.deleteById(remoteId, remotePath)
    }

    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
        isFolder: Boolean,
    ) {
        refuse(remotePath, remoteId)
        if (inner is TypedDeleteProvider) inner.deleteById(remoteId, remotePath, isFolder)
        else inner.deleteById(remoteId, remotePath)
    }

    // gkrost/unidrive-cli#831: each guarded item is refused on its own (its answer); the others go on as one batch.
    override suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> {
        val answers = arrayOfNulls<Throwable>(items.size)
        val passed = items.indices.filter { i ->
            try {
                refuse(items[i].remotePath, items[i].remoteId)
                true
            } catch (e: ProviderException) {
                answers[i] = e
                false
            }
        }
        inner.deleteMany(passed.map { items[it] }).forEachIndexed { k, answer -> answers[passed[k]] = answer }
        return answers.toList()
    }

    // archive#1178: a delete for good is a delete; `CloudProvider by inner` would hand it past the guard.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> {
        refuse(remotePath)
        return inner.deletePermanently(remotePath)
    }

    override suspend fun deletePermanentlyById(
        remoteId: String,
        remotePath: String,
    ): CapabilityResult<Unit> {
        refuse(remotePath, remoteId)
        return inner.deletePermanentlyById(remoteId, remotePath)
    }

    override suspend fun restoreVersion(
        remotePath: String,
        versionId: String,
        remoteId: String?,
    ): CapabilityResult<org.krost.unidrive.VersionRestoreOutcome> {
        refuse(remotePath, remoteId)
        return inner.restoreVersion(remotePath, versionId, remoteId)
    }

    override suspend fun pruneVersions(
        remotePath: String,
        versions: List<org.krost.unidrive.RemoteVersion>,
        remoteId: String?,
    ): CapabilityResult<org.krost.unidrive.VersionPruneOutcome> {
        refuse(remotePath, remoteId)
        return inner.pruneVersions(remotePath, versions, remoteId)
    }

    // gkrost/universal-drive-core#1385: the abandon of an upload can delete the item it reserved; `by inner` would hand it past the guard.
    override suspend fun abandonNewUpload(remotePath: String) {
        refuse(remotePath)
        inner.abandonNewUpload(remotePath)
    }

    override suspend fun createFolder(path: String): CloudItem {
        refuse(path)
        return inner.createFolder(path)
    }

    override suspend fun createFolders(paths: List<String>): List<CloudItem> {
        paths.forEach(::refuse)
        return inner.createFolders(paths)
    }

    // #968: a time change is a write; the namespaces refuse it like the others.
    override suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: java.time.Instant,
        ifMatch: String?,
    ): org.krost.unidrive.CapabilityResult<CloudItem> {
        refuse(remotePath, remoteId)
        return inner.setModifiedTime(remoteId, remotePath, modified, ifMatch)
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        refuse(fromPath)
        refuse(toPath)
        return inner.move(fromPath, toPath, ifMatchETag)
    }

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem {
        refuse(fromPath)
        refuse(toPath)
        refuse(fromPath, remoteId)
        return inner.moveById(remoteId, fromPath, toPath, ifMatchETag)
    }
}
