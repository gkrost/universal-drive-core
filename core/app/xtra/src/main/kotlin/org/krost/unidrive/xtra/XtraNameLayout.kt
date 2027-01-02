package org.krost.unidrive.xtra

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.text.Normalizer
import java.util.UUID

data class XtraNameEntry(
    val cleartextPath: String,
    val name: String,
    val isFolder: Boolean,
    val remotePath: String,
    val size: Long,
    val conflictSuffix: String? = null,
)

enum class XtraNameIssueKind {
    ORPHAN_BUCKET,
    MISSING_DIR_NODE,
    MISSING_DIR_BACKUP,
    CORRUPT_DIR_NODE,
    INVALID_NAME_FILE,
    NAME_COLLISION,
}

data class XtraNameIssue(
    val kind: XtraNameIssueKind,
    val path: String,
    val detail: String,
)

data class XtraNameScanReport(
    val issues: List<XtraNameIssue>,
    val repairedCount: Int = 0,
) {
    val isHealthy: Boolean
        get() = issues.isEmpty()
}

class XtraNameCollisionException(
    message: String,
) : IOException(message)

class XtraNameLayout(
    private val provider: CloudProvider,
    val codec: XtraNameCodec,
    private val dirIdCache: XtraDirIdCache = InMemoryXtraDirIdCache(),
) {
    suspend fun ensureRoot() {
        val rootBucket = "/${codec.bucketPath(XtraNameCodec.ROOT_DIR_ID)}"
        ensureFolderChain(provider, rootBucket)
        dirIdCache.put("/", XtraNameCodec.ROOT_DIR_ID)
    }

    suspend fun resolveDirId(cleartextDirPath: String): String {
        val normalized = normalizePath(cleartextDirPath)
        if (normalized == "/") return XtraNameCodec.ROOT_DIR_ID
        val cached = dirIdCache.get(normalized)
        if (cached != null) {
            if (exists(provider, "/${codec.bucketPath(cached)}")) return cached
            dirIdCache.invalidateSubtree(normalized)
            throw XtraNameFormatException("Stale cached dirId for $normalized; cache entry invalidated")
        }
        var currentDirId = XtraNameCodec.ROOT_DIR_ID
        var currentPath = ""
        for (segment in splitSegments(normalized)) {
            currentPath = "$currentPath/$segment"
            val cachedSeg = dirIdCache.get(currentPath)
            if (cachedSeg != null) {
                if (!exists(provider, "/${codec.bucketPath(cachedSeg)}")) {
                    dirIdCache.invalidateSubtree(currentPath)
                    throw XtraNameFormatException("Stale cached dirId for $currentPath; cache entry invalidated")
                }
                currentDirId = cachedSeg
                continue
            }
            val node = encodeEntryPath(codec, currentDirId, segment).entryPath
            val dirFile = "$node/${XtraNameCodec.DIR_FILE}"
            val bytes = readBytes(provider, dirFile)
            val childId = codec.decryptDirIdNode(bytes)
            dirIdCache.put(currentPath, childId)
            currentDirId = childId
        }
        return currentDirId
    }

    suspend fun createFolder(cleartextPath: String): String {
        ensureRoot()
        val normalized = normalizePath(cleartextPath)
        require(normalized != "/") { "Cannot create root folder" }
        val (parentPath, name) = splitParentAndName(normalized)
        val parentDirId = resolveDirId(parentPath)
        val node = encodeEntryPath(codec, parentDirId, name)
        if (exists(provider, node.entryPath)) {
            throw XtraNameCollisionException("Entry already exists at $normalized")
        }
        val childDirId = UUID.randomUUID().toString()
        val childBucket = "/${codec.bucketPath(childDirId)}"
        ensureFolderChain(provider, childBucket)
        writeBytes(provider, "$childBucket/${XtraNameCodec.DIR_ID_BACKUP_FILE}", codec.encryptDirIdBackup(childDirId))
        ensureFolderChain(provider, node.entryPath)
        if (node.fullEncName != null) {
            writeBytes(provider, "${node.entryPath}/${XtraNameCodec.NAME_FILE}", node.fullEncName.toByteArray(Charsets.UTF_8))
        }
        writeBytes(provider, "${node.entryPath}/${XtraNameCodec.DIR_FILE}", codec.encryptDirIdNode(childDirId))
        dirIdCache.put(normalized, childDirId)
        return childDirId
    }

    suspend fun putFile(
        cleartextPath: String,
        content: ByteArray,
    ): String {
        ensureRoot()
        val normalized = normalizePath(cleartextPath)
        require(normalized != "/") { "Cannot write file at root path" }
        val (parentPath, name) = splitParentAndName(normalized)
        val parentDirId = resolveDirId(parentPath)
        val node = encodeEntryPath(codec, parentDirId, name)
        if (exists(provider, "${node.entryPath}/${XtraNameCodec.DIR_FILE}")) {
            throw XtraNameCollisionException("Directory already exists at $normalized")
        }
        val targetPath =
            if (node.fullEncName != null) {
                ensureFolderChain(provider, node.entryPath)
                writeBytes(provider, "${node.entryPath}/${XtraNameCodec.NAME_FILE}", node.fullEncName.toByteArray(Charsets.UTF_8))
                "${node.entryPath}/${XtraNameCodec.CONTENTS_FILE}"
            } else {
                node.entryPath
            }
        writeBytes(provider, targetPath, content)
        return targetPath
    }

    suspend fun getFile(cleartextPath: String): ByteArray {
        val normalized = normalizePath(cleartextPath)
        val (parentPath, name) = splitParentAndName(normalized)
        val parentDirId = resolveDirId(parentPath)
        val node = encodeEntryPath(codec, parentDirId, name)
        val targetPath =
            if (node.fullEncName != null) {
                validateShortNode(provider, codec, node.entryPath, node.entryPath.substringAfterLast('/'))
                "${node.entryPath}/${XtraNameCodec.CONTENTS_FILE}"
            } else {
                node.entryPath
            }
        return readBytes(provider, targetPath)
    }

    suspend fun listChildren(cleartextDirPath: String): List<XtraNameEntry> {
        val normalized = normalizePath(cleartextDirPath)
        val dirId = resolveDirId(normalized)
        val bucket = "/${codec.bucketPath(dirId)}"
        val items = provider.listChildren(bucket)
        val entries = mutableListOf<XtraNameEntry>()
        val seenNames = mutableSetOf<String>()
        for (item in items) {
            if (item.name == XtraNameCodec.DIR_ID_BACKUP_FILE) continue
            val entry = decodeBucketItem(provider, codec, normalized, dirId, item)
            val key = Normalizer.normalize(entry.name, Normalizer.Form.NFC)
            if (!seenNames.add(key)) {
                throw XtraNameCollisionException("Duplicate decoded name '$key' in $normalized")
            }
            entries += entry
        }
        return entries.sortedBy { it.name }
    }

    suspend fun moveFolder(
        fromPath: String,
        toPath: String,
    ) {
        val src = normalizePath(fromPath)
        val dst = normalizePath(toPath)
        require(src != "/" && dst != "/") { "Cannot move root folder" }
        val (srcParent, srcName) = splitParentAndName(src)
        val (dstParent, dstName) = splitParentAndName(dst)
        val srcParentId = resolveDirId(srcParent)
        val dstParentId = resolveDirId(dstParent)
        val childDirId = resolveDirId(src)
        val srcNode = encodeEntryPath(codec, srcParentId, srcName)
        val dstNode = encodeEntryPath(codec, dstParentId, dstName)
        if (exists(provider, dstNode.entryPath)) {
            throw XtraNameCollisionException("Destination already exists: $dst")
        }
        ensureFolderChain(provider, dstNode.entryPath)
        if (dstNode.fullEncName != null) {
            writeBytes(provider, "${dstNode.entryPath}/${XtraNameCodec.NAME_FILE}", dstNode.fullEncName.toByteArray(Charsets.UTF_8))
        }
        writeBytes(provider, "${dstNode.entryPath}/${XtraNameCodec.DIR_FILE}", codec.encryptDirIdNode(childDirId))
        deleteNodeRecursively(provider, srcNode.entryPath)
        dirIdCache.renameSubtree(src, dst)
    }

    suspend fun deleteFile(cleartextPath: String) {
        val normalized = normalizePath(cleartextPath)
        val (parentPath, name) = splitParentAndName(normalized)
        val parentDirId = resolveDirId(parentPath)
        val node = encodeEntryPath(codec, parentDirId, name)
        if (exists(provider, "${node.entryPath}/${XtraNameCodec.DIR_FILE}")) {
            throw XtraNameFormatException("Path is a directory, not a file: $normalized")
        }
        deleteNodeRecursively(provider, node.entryPath)
    }

    suspend fun deleteFolder(cleartextPath: String) {
        val normalized = normalizePath(cleartextPath)
        require(normalized != "/") { "Cannot delete root folder" }
        val (parentPath, name) = splitParentAndName(normalized)
        val parentDirId = resolveDirId(parentPath)
        val node = encodeEntryPath(codec, parentDirId, name)
        deleteNodeRecursively(provider, node.entryPath)
        dirIdCache.invalidateSubtree(normalized)
    }

    suspend fun recoverMissingDirNode(
        parentCleartextPath: String,
        folderName: String,
        orphanBucketPath: String,
    ): String {
        val parentDirId = resolveDirId(parentCleartextPath)
        val backupBytes = readBytes(provider, "$orphanBucketPath/${XtraNameCodec.DIR_ID_BACKUP_FILE}")
        val dirId = codec.decryptDirIdBackup(backupBytes)
        val expectedBucket = "/${codec.bucketPath(dirId)}"
        if (expectedBucket != orphanBucketPath) {
            throw XtraNameFormatException("Backup dirid.c9r does not match bucket path $orphanBucketPath")
        }
        val node = encodeEntryPath(codec, parentDirId, folderName)
        ensureFolderChain(provider, node.entryPath)
        if (node.fullEncName != null) {
            writeBytes(provider, "${node.entryPath}/${XtraNameCodec.NAME_FILE}", node.fullEncName.toByteArray(Charsets.UTF_8))
        }
        writeBytes(provider, "${node.entryPath}/${XtraNameCodec.DIR_FILE}", codec.encryptDirIdNode(dirId))
        val fullPath = if (normalizePath(parentCleartextPath) == "/") "/$folderName" else "${normalizePath(parentCleartextPath)}/$folderName"
        dirIdCache.put(fullPath, dirId)
        return dirId
    }

    suspend fun scanAndRepair(repairFromBackup: Boolean = false): XtraNameScanReport {
        val issues = mutableListOf<XtraNameIssue>()
        var repaired = 0
        val buckets = listAllBuckets(provider)
        val scan = ScanState(mutableSetOf(XtraNameCodec.ROOT_DIR_ID), mutableListOf(), issues)
        val backupDirIds = mutableMapOf<String, String>()

        for (bucket in buckets) {
            val backupPath = "$bucket/${XtraNameCodec.DIR_ID_BACKUP_FILE}"
            val dirId = readBackupId(provider, codec, backupPath, issues)
            if (dirId != null) {
                backupDirIds[dirId] = bucket
            } else if (bucket != "/${codec.bucketPath(XtraNameCodec.ROOT_DIR_ID)}") {
                issues += XtraNameIssue(XtraNameIssueKind.MISSING_DIR_BACKUP, bucket, "Missing ${XtraNameCodec.DIR_ID_BACKUP_FILE}")
            }
            val items = runCatching { provider.listChildren(bucket) }.getOrDefault(emptyList())
            val seenNames = mutableSetOf<String>()
            for (item in items) {
                if (item.name == XtraNameCodec.DIR_ID_BACKUP_FILE) continue
                scanBucketItem(provider, codec, bucket, dirId, item, seenNames, scan)
            }
        }

        val orphanIds = backupDirIds.keys - scan.referencedDirIds
        if (repairFromBackup && orphanIds.size == 1 && scan.missingDirNodes.size == 1) {
            val onlyDirId = orphanIds.single()
            val targetNode = scan.missingDirNodes.single()
            writeBytes(provider, "$targetNode/${XtraNameCodec.DIR_FILE}", codec.encryptDirIdNode(onlyDirId))
            scan.referencedDirIds += onlyDirId
            repaired++
        } else {
            for (node in scan.missingDirNodes) {
                issues += XtraNameIssue(XtraNameIssueKind.MISSING_DIR_NODE, node, "Missing ${XtraNameCodec.DIR_FILE}")
            }
        }
        for (orphanId in backupDirIds.keys - scan.referencedDirIds) {
            val bucket = backupDirIds.getValue(orphanId)
            issues += XtraNameIssue(XtraNameIssueKind.ORPHAN_BUCKET, bucket, "Bucket not referenced by any ${XtraNameCodec.DIR_FILE}")
        }
        return XtraNameScanReport(issues = issues, repairedCount = repaired)
    }
}

private class ScanState(
    val referencedDirIds: MutableSet<String>,
    val missingDirNodes: MutableList<String>,
    val issues: MutableList<XtraNameIssue>,
)

private data class EncodedEntryPath(
    val entryPath: String,
    val fullEncName: String?,
)

private fun encodeEntryPath(
    codec: XtraNameCodec,
    parentDirId: String,
    name: String,
): EncodedEntryPath {
    val encName = codec.encryptName(name, parentDirId)
    val encoded = codec.encodeNode(encName)
    val parentBucket = "/${codec.bucketPath(parentDirId)}"
    return when (encoded) {
        is EncodedNode.Normal -> EncodedEntryPath("$parentBucket/${encoded.nodeName}", null)
        is EncodedNode.Shortened -> EncodedEntryPath("$parentBucket/${encoded.dirName}", encoded.fullEncName)
    }
}

private suspend fun scanBucketItem(
    provider: CloudProvider,
    codec: XtraNameCodec,
    bucket: String,
    parentDirId: String?,
    item: CloudItem,
    seenNames: MutableSet<String>,
    scan: ScanState,
) {
    val nodePath = "$bucket/${item.name}"
    if (item.name.endsWith(XtraNameCodec.SHORT_SUFFIX)) {
        val fullEnc = readValidShortName(provider, codec, nodePath, item.name, scan.issues) ?: return
        if (parentDirId != null) checkCollision(codec, fullEnc, parentDirId, nodePath, seenNames, scan.issues)
        val dirPath = "$nodePath/${XtraNameCodec.DIR_FILE}"
        val contentsPath = "$nodePath/${XtraNameCodec.CONTENTS_FILE}"
        when {
            exists(provider, dirPath) -> readDirNode(provider, codec, dirPath, scan.referencedDirIds, scan.issues)
            !exists(provider, contentsPath) -> scan.missingDirNodes += nodePath
        }
        return
    }
    if (parentDirId != null) checkCollision(codec, item.name, parentDirId, nodePath, seenNames, scan.issues)
    if (item.isFolder) {
        val dirPath = "$nodePath/${XtraNameCodec.DIR_FILE}"
        if (exists(provider, dirPath)) {
            readDirNode(provider, codec, dirPath, scan.referencedDirIds, scan.issues)
        } else {
            scan.missingDirNodes += nodePath
        }
    }
}

private fun checkCollision(
    codec: XtraNameCodec,
    encName: String,
    parentDirId: String,
    nodePath: String,
    seenNames: MutableSet<String>,
    issues: MutableList<XtraNameIssue>,
) {
    val conflict = codec.parseConflictCopy(encName)
    val rawEnc = conflict?.baseNodeName ?: encName
    val cleartext = runCatching { codec.decryptName(rawEnc, parentDirId) }.getOrNull() ?: return
    val display = if (conflict != null) "$cleartext${conflict.suffix}" else cleartext
    val normalized = Normalizer.normalize(display, Normalizer.Form.NFC)
    if (!seenNames.add(normalized)) {
        issues += XtraNameIssue(XtraNameIssueKind.NAME_COLLISION, nodePath, "Collision on name '$normalized'")
    }
}

private suspend fun readBackupId(
    provider: CloudProvider,
    codec: XtraNameCodec,
    backupPath: String,
    issues: MutableList<XtraNameIssue>,
): String? {
    if (!exists(provider, backupPath)) return null
    return try {
        codec.decryptDirIdBackup(readBytes(provider, backupPath))
    } catch (e: XtraNameFormatException) {
        issues += XtraNameIssue(XtraNameIssueKind.CORRUPT_DIR_NODE, backupPath, e.message ?: "Corrupt backup")
        null
    }
}

private suspend fun readDirNode(
    provider: CloudProvider,
    codec: XtraNameCodec,
    dirPath: String,
    referencedDirIds: MutableSet<String>,
    issues: MutableList<XtraNameIssue>,
) {
    try {
        referencedDirIds += codec.decryptDirIdNode(readBytes(provider, dirPath))
    } catch (e: XtraNameFormatException) {
        issues += XtraNameIssue(XtraNameIssueKind.CORRUPT_DIR_NODE, dirPath, e.message ?: "Corrupt dir node")
    }
}

private suspend fun readValidShortName(
    provider: CloudProvider,
    codec: XtraNameCodec,
    nodePath: String,
    shortDirName: String,
    issues: MutableList<XtraNameIssue>,
): String? {
    val nameFile = "$nodePath/${XtraNameCodec.NAME_FILE}"
    return try {
        val fullEnc = String(readBytes(provider, nameFile), Charsets.UTF_8)
        codec.validateShortName(shortDirName, fullEnc)
        fullEnc
    } catch (e: XtraNameFormatException) {
        issues += XtraNameIssue(XtraNameIssueKind.INVALID_NAME_FILE, nameFile, e.message ?: "Invalid name.c9s")
        null
    } catch (e: ProviderException) {
        issues += XtraNameIssue(XtraNameIssueKind.INVALID_NAME_FILE, nameFile, e.message ?: "Missing name.c9s")
        null
    } catch (e: FileNotFoundException) {
        issues += XtraNameIssue(XtraNameIssueKind.INVALID_NAME_FILE, nameFile, e.message ?: "Missing name.c9s")
        null
    }
}

private suspend fun decodeBucketItem(
    provider: CloudProvider,
    codec: XtraNameCodec,
    parentCleartextPath: String,
    parentDirId: String,
    item: CloudItem,
): XtraNameEntry {
    val conflict = codec.parseConflictCopy(item.name)
    val effectiveName = conflict?.baseNodeName ?: item.name
    val isShort = effectiveName.endsWith(XtraNameCodec.SHORT_SUFFIX)
    val encNodeName =
        if (isShort) {
            validateShortNode(provider, codec, item.path, effectiveName)
        } else {
            effectiveName
        }
    val baseCleartext = codec.decryptName(encNodeName, parentDirId)
    val displayName =
        if (conflict != null) {
            val dot = baseCleartext.lastIndexOf('.')
            if (dot > 0) baseCleartext.substring(0, dot) + conflict.suffix + baseCleartext.substring(dot)
            else baseCleartext + conflict.suffix
        } else {
            baseCleartext
        }
    val isFolder = item.isFolder && exists(provider, "${item.path}/${XtraNameCodec.DIR_FILE}")
    val size =
        when {
            isFolder -> 0L
            isShort -> runCatching { provider.getMetadata("${item.path}/${XtraNameCodec.CONTENTS_FILE}").size }.getOrDefault(0L)
            else -> item.size
        }
    val childPath = if (parentCleartextPath == "/") "/$displayName" else "$parentCleartextPath/$displayName"
    return XtraNameEntry(
        cleartextPath = childPath,
        name = displayName,
        isFolder = isFolder,
        remotePath = item.path,
        size = size,
        conflictSuffix = conflict?.suffix,
    )
}

private suspend fun validateShortNode(
    provider: CloudProvider,
    codec: XtraNameCodec,
    nodePath: String,
    shortDirName: String,
): String {
    val nameFile = "$nodePath/${XtraNameCodec.NAME_FILE}"
    val fullEnc = String(readBytes(provider, nameFile), Charsets.UTF_8)
    codec.validateShortName(shortDirName, fullEnc)
    return fullEnc
}

private suspend fun listAllBuckets(provider: CloudProvider): List<String> {
    val dataRoot = "/${XtraNameCodec.DATA_DIR}"
    if (!exists(provider, dataRoot)) return emptyList()
    val result = mutableListOf<String>()
    for (prefix in provider.listChildren(dataRoot)) {
        if (!prefix.isFolder) continue
        for (bucket in provider.listChildren(prefix.path)) {
            if (bucket.isFolder) result += bucket.path
        }
    }
    return result.sorted()
}

private suspend fun exists(
    provider: CloudProvider,
    remotePath: String,
): Boolean =
    try {
        provider.getMetadata(remotePath)
        true
    } catch (_: ProviderException) {
        false
    } catch (_: FileNotFoundException) {
        false
    }

private suspend fun ensureFolderChain(
    provider: CloudProvider,
    remotePath: String,
) {
    var current = ""
    for (segment in splitSegments(remotePath)) {
        current = "$current/$segment"
        if (!exists(provider, current)) {
            provider.createFolder(current)
        }
    }
}

private suspend fun deleteNodeRecursively(
    provider: CloudProvider,
    remotePath: String,
) {
    if (!exists(provider, remotePath)) return
    val meta = provider.getMetadata(remotePath)
    if (meta.isFolder) {
        for (child in provider.listChildren(remotePath)) {
            deleteNodeRecursively(provider, child.path)
        }
    }
    provider.delete(remotePath, null)
}

private suspend fun writeBytes(
    provider: CloudProvider,
    remotePath: String,
    bytes: ByteArray,
) {
    val tmp: Path = Files.createTempFile("unidrive-xtra-name-", ".tmp")
    try {
        Files.write(tmp, bytes)
        provider.upload(tmp, remotePath)
    } finally {
        Files.deleteIfExists(tmp)
    }
}

private suspend fun readBytes(
    provider: CloudProvider,
    remotePath: String,
): ByteArray {
    val tmp: Path = Files.createTempFile("unidrive-xtra-name-", ".tmp")
    try {
        provider.download(remotePath, tmp)
        return Files.readAllBytes(tmp)
    } finally {
        Files.deleteIfExists(tmp)
    }
}

private fun normalizePath(raw: String): String {
    val nfc = Normalizer.normalize(raw.trim(), Normalizer.Form.NFC).trimEnd('/')
    return if (nfc.isEmpty()) "/" else if (nfc.startsWith('/')) nfc else "/$nfc"
}

private fun splitSegments(path: String): List<String> =
    path.trim('/').split('/').filter { it.isNotEmpty() }

private fun splitParentAndName(path: String): Pair<String, String> {
    val idx = path.lastIndexOf('/')
    val parent = if (idx <= 0) "/" else path.substring(0, idx)
    return parent to path.substring(idx + 1)
}
