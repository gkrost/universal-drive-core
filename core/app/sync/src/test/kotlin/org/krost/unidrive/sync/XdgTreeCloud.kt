package org.krost.unidrive.sync

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import org.krost.unidrive.Capability
import org.krost.unidrive.CaseSensitivity
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext

/** An in-memory cloud tree, folding case or not ([folds]), with a change feed or a full listing. [calls] holds every write. */
internal class XdgTreeCloud(
    private val fullListing: Boolean,
    private val folds: Boolean,
) : CloudProvider {
    override val allowsDuplicateNames = false
    override val id = "tree-cloud"
    override val displayName = "Tree Cloud"
    override var isAuthenticated = true
    override val deltaIsFullListing: Boolean get() = fullListing
    override val caseSensitivity = if (folds) CaseSensitivity.INSENSITIVE_PRESERVING else CaseSensitivity.SENSITIVE

    override fun capabilities(): Set<Capability> = setOf(Capability.Delta)

    class Node(
        var path: String,
        val id: String,
        val folder: Boolean,
        var bytes: ByteArray,
        var version: Long,
    ) {
        var written: Instant = Instant.now()
    }

    val nodes = mutableListOf<Node>()
    val log = mutableListOf<CloudItem>()
    val calls = mutableListOf<String>()

    /** Called with the name of every request before it is answered: a test counts them, or throws in one of them. */
    var onRequest: (String) -> Unit = {}

    /** Requests for a listing from the start; a change feed has one at the first sync. */
    var fullListings = 0

    /** Items a page of [delta] holds. */
    var pageSize = Int.MAX_VALUE

    /** Whether the feed names a renamed folder alone, not what is in it. */
    var renamesFolderAlone = false

    /** Whether the root cannot be listed, as with a provider that has no such call. */
    var rootUnlisted = false

    /** Whether a listing ends without all items. */
    var incomplete = false

    /** How many of the next uploads fail. */
    var failUploads = 0

    /** The content of every upload, in order. */
    val sent = mutableListOf<String>()
    private var nextId = 0

    private fun find(path: String) = nodes.firstOrNull { it.path.equals(path, ignoreCase = folds) }

    private fun Node.item(deleted: Boolean = false) =
        CloudItem(
            id = id,
            name = path.substringAfterLast('/'),
            path = path,
            size = bytes.size.toLong(),
            isFolder = folder,
            modified = written,
            created = Instant.parse("2026-01-01T00:00:00Z"),
            hash = null,
            mimeType = null,
            deleted = deleted,
        )

    /** A write under a folder keeps the folder's own spelling; a missing parent is made. */
    private fun placed(path: String): String {
        val parent = path.substringBeforeLast('/')
        if (parent.isEmpty()) return path
        val folder = find(parent) ?: add(placed(parent), folder = true)
        return folder.path + "/" + path.substringAfterLast('/')
    }

    private fun add(
        path: String,
        folder: Boolean,
        bytes: ByteArray = ByteArray(0),
    ): Node = Node(path, "n${nextId++}", folder, bytes, nextId.toLong()).also { nodes += it; log += it.item() }

    fun touch(path: String) {
        val node = find(path)!!
        node.version += 1000
        log += node.item()
    }

    fun put(
        path: String,
        content: String?,
    ) {
        val node = find(path)
        if (node == null) {
            add(placed(path), content == null, content?.toByteArray() ?: ByteArray(0))
        } else {
            node.bytes = content!!.toByteArray()
            node.version += 1000
            log += node.item()
        }
    }

    /** What another device does: a delete or a rename that is not one of this engine's [calls]. */
    fun drop(path: String) = remove(need(path))

    fun rename(
        from: String,
        to: String,
    ) = relocate(need(from), to)

    /** Every file with its content, and every folder that holds none. */
    fun tree(): Map<String, String?> =
        nodes.filter { n -> !n.folder || nodes.none { it.path.startsWith(n.path + "/") } }.associate { it.path to if (it.folder) null else String(it.bytes) }

    // The engine sends and fetches in parallel; the lists here are plain ones.
    private fun <T> locked(request: () -> T): T = synchronized(nodes) { request() }

    private fun need(path: String) = find(path) ?: throw ProviderException("Item not found: $path", httpStatus = 404)

    private fun needId(id: String) = nodes.firstOrNull { it.id == id } ?: throw ProviderException("Item not found: $id", httpStatus = 404)

    override suspend fun authenticate() {}

    var rootListings = 0

    override suspend fun listChildren(path: String): List<CloudItem> =
        locked {
            onRequest("list $path")
            if (path == "/") {
                rootListings++
                if (rootUnlisted) throw ProviderException("The root cannot be listed", httpStatus = 501)
            }
            val parent = path.trimEnd('/')
            return@locked nodes.filter { it.path.substringBeforeLast('/').equals(parent, ignoreCase = folds) }.map { it.item() }
        }

    override suspend fun getMetadata(path: String): CloudItem =
        locked {
            onRequest("look at $path")
            return@locked need(path).item()
        }

    private fun write(
        node: Node,
        destination: Path,
    ): Long {
        Files.createDirectories(destination.parent)
        Files.write(destination, node.bytes)
        return node.bytes.size.toLong()
    }

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long =
        locked {
            onRequest("download $remotePath")
            return@locked write(need(remotePath), destination)
        }

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long =
        locked {
            onRequest("download $remotePath")
            return@locked write(needId(remoteId), destination)
        }

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem =
        locked {
            if (failUploads > 0) {
                failUploads--
                throw ProviderException("Upload refused", httpStatus = 500)
            }
            onRequest("upload $remotePath id=$existingRemoteId")
            calls += "upload $remotePath id=$existingRemoteId"
            val byId = existingRemoteId?.let { id -> nodes.firstOrNull { it.id == id } }
            val node = byId ?: find(remotePath) ?: add(placed(remotePath), folder = false)
            node.bytes = Files.readAllBytes(localPath)
            sent += String(node.bytes)
            node.version += 1000
            node.written = Instant.now()
            log += node.item()
            return@locked node.item()
        }

    override suspend fun createFolder(path: String): CloudItem =
        locked {
            onRequest("createFolder $path")
            calls += "createFolder $path"
            return@locked (find(path) ?: add(placed(path), folder = true)).item()
        }

    private fun remove(node: Node) {
        nodes.filter { it === node || it.path.startsWith(node.path + "/") }.forEach {
            nodes.remove(it)
            log += it.item(deleted = true)
        }
    }

    override suspend fun delete(
        remotePath: String,
        ifMatchETag: String?,
    ) =
        locked {
            onRequest("DELETE $remotePath")
            calls += "DELETE $remotePath"
            remove(need(remotePath))
        }

    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) =
        locked {
            onRequest("DELETE $remotePath id=$remoteId")
            calls += "DELETE $remotePath id=$remoteId"
            remove(needId(remoteId))
        }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem =
        locked {
            onRequest("MOVE $fromPath -> $toPath")
            calls += "MOVE $fromPath -> $toPath"
            return@locked relocate(need(fromPath), toPath)
        }

    private fun relocate(
        node: Node,
        toPath: String,
    ): CloudItem {
        if (find(toPath).let { it != null && it !== node }) throw ProviderException("Name taken: $toPath", httpStatus = 409)
        val from = node.path
        val to = placed(toPath)
        nodes.filter { it === node || it.path.startsWith("$from/") }.forEach {
            it.path = to + it.path.removePrefix(from)
            it.version += 1000
            if (it === node || !renamesFolderAlone) log += it.item()
        }
        return node.item()
    }

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage =
        locked {
            onRequest("delta $cursor")
            // A cursor between two pages: what it started from, how much is served, where the feed goes on.
            val (from, served, end) = if (cursor != null && ':' in cursor) cursor.split(':') else listOf(cursor.orEmpty(), "0", log.size.toString())
            if (from.isEmpty() && served == "0") fullListings++
            val all =
                if (fullListing || from.isEmpty()) {
                    nodes.sortedByDescending { it.path }.map { it.item() }
                } else {
                    log.subList(from.toInt(), end.toInt()).associateBy { it.id }.values.toList()
                }
            val page = all.drop(served.toInt()).take(pageSize)
            val next = served.toInt() + page.size
            val more = next < all.size
            return@locked DeltaPage(items = page, cursor = if (more) "$from:$next:$end" else end, hasMore = more, complete = !incomplete)
        }

    override suspend fun quota(): QuotaInfo = QuotaInfo(total = 1L shl 40, used = 0, remaining = 1L shl 40)
}
