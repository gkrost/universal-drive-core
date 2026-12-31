package org.krost.unidrive.sync

import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

/**
 * XDG user-dir locale aliasing.
 *
 * A German install calls `Pictures` `Bilder`, while the cloud holds whichever name was created there first (the
 * canonical name). Without aliasing the reconciler would see the local folder as new and create a parallel cloud tree.
 * [XdgLocaleDirAliases] maps a local top-level name to the canonical one. Only top-level folders are aliased, and the
 * existing cloud folder wins. The alias groups and the user-dirs.dirs path are passed in, so tests inject their own.
 */

/** Well-known folder names per XDG dir across common locales: any two names of one set are aliases. */
internal val XDG_ALIAS_GROUPS: List<Set<String>> = listOf(
    // XDG_DESKTOP_DIR
    setOf("Desktop", "Escritorio", "Bureau", "Schreibtisch", "Scrivania",
          "Área de Trabalho", "Bureaublad", "Pulpit", "Рабочий стол"),
    // XDG_DOWNLOAD_DIR  (also covers common variant "Downloads" en/de)
    setOf("Downloads", "Download", "Téléchargements", "Descargas",
          "Scaricati", "Transferências", "Pobrane", "Загрузки"),
    // XDG_DOCUMENTS_DIR
    setOf("Documents", "Dokumente", "Documentos", "Mes documents",
          "Documenti", "Documenten", "Dokumenty", "Документы"),
    // XDG_MUSIC_DIR
    setOf("Music", "Musik", "Música", "Musique", "Musica",
          "Muziek", "Muzyka", "Музыка"),
    // XDG_PICTURES_DIR
    setOf("Pictures", "Bilder", "Imágenes", "Images", "Foto", "Immagini",
          "Imagens", "Afbeeldingen", "Obrazy", "Изображения"),
    // XDG_VIDEOS_DIR
    setOf("Videos", "Video", "Vidéos", "Vídeos",
          "Video's", "Wideo", "Видео"),
    // XDG_TEMPLATES_DIR
    setOf("Templates", "Vorlagen", "Plantillas", "Modèles", "Modelli",
          "Modelos", "Sjablonen", "Szablony", "Шаблоны"),
    // XDG_PUBLICSHARE_DIR
    setOf("Public", "Öffentlich", "Público", "Pubblica",
          "Openbaar", "Publiczny", "Общедоступные"),
)

/**
 * Parses a `user-dirs.dirs` file (`XDG_PICTURES_DIR="$HOME/Bilder"`) into `XDG_*_DIR` -> folder basename. Empty when the
 * file does not exist or cannot be read.
 */
fun parseUserDirsFile(path: Path): Map<String, String> {
    if (!Files.exists(path)) return emptyMap()
    return try {
        Files.readAllLines(path)
            .filter { it.isNotBlank() && !it.trimStart().startsWith('#') }
            .mapNotNull { line ->
                val eq = line.indexOf('=')
                if (eq < 0) return@mapNotNull null
                val key = line.substring(0, eq).trim()
                if (!key.startsWith("XDG_") || !key.endsWith("_DIR")) return@mapNotNull null
                // Value is quoted, may contain $HOME prefix.
                val raw = line.substring(eq + 1).trim().removeSurrounding("\"").removeSurrounding("'")
                // The basename; a bare $HOME (no subdirectory) is skipped.
                val basename = raw
                    .removePrefix("\$HOME/")
                    .removePrefix("~/")
                    .trimEnd('/')
                    .substringAfterLast('/')
                    .ifEmpty { null } ?: return@mapNotNull null
                if (basename.startsWith('$')) return@mapNotNull null
                key to basename
            }.toMap()
    } catch (e: Exception) {
        // A local infrastructure path, in clear on purpose; cloud paths are hashed.
        LoggerFactory.getLogger("XdgUserDirs").warn("Could not parse user-dirs file {}: {}", path, e.message)
        emptyMap()
    }
}

/**
 * Resolves local folder names to their cloud-canonical names when the two are locale aliases of one XDG user dir.
 *
 * @param localToCanonical `localFolderName` -> cloud canonical name (see [build]).
 */
class XdgLocaleDirAliases private constructor(
    private val localToCanonical: Map<String, String>,
) {
    /** The canonical cloud name for [localName], or null when no alias applies. */
    fun canonicalFor(localName: String): String? = localToCanonical[localName]

    /**
     * The full `localAliasName` -> canonical mapping, every locale variant: the reconciler builds the reverse lookup from
     * it (a delta at `/Pictures/...` onto the local `/Bilder/...`) and resolves several aliases against the disk.
     */
    fun localToCanonicalMap(): Map<String, String> = localToCanonical

    /** True when this instance has no mappings (fast-path no-op). */
    val isEmpty: Boolean get() = localToCanonical.isEmpty()

    /** [path] with an aliased top-level component replaced: `/Bilder/a.jpg` -> `/Pictures/a.jpg`. */
    fun translatePath(path: String): String {
        if (isEmpty) return path
        val noSlash = path.removePrefix("/")
        val slash = noSlash.indexOf('/')
        val top = if (slash < 0) noSlash else noSlash.substring(0, slash)
        val canonical = localToCanonical[top] ?: return path
        val rest = if (slash < 0) "" else noSlash.substring(slash) // includes leading '/'
        return "/$canonical$rest"
    }

    companion object {
        /** A no-op instance that never translates anything. */
        val NONE: XdgLocaleDirAliases = XdgLocaleDirAliases(emptyMap())

        /**
         * Builds the mapping from the existing cloud top-level folder names.
         *
         * @param userDirsOverrides `XDG_*_DIR` -> the current locale's folder name from user-dirs.dirs.
         * @param aliasGroups replaces [XDG_ALIAS_GROUPS] in tests.
         */
        fun build(
            remoteTopLevelNames: Set<String>,
            userDirsOverrides: Map<String, String> = emptyMap(),
            aliasGroups: List<Set<String>> = XDG_ALIAS_GROUPS,
        ): XdgLocaleDirAliases {
            if (remoteTopLevelNames.isEmpty()) return NONE

            // Reverse lookup for this call's aliasGroups.
            val nameToGroup = HashMap<String, Set<String>>()
            for (group in aliasGroups) {
                for (name in group) nameToGroup[name.lowercase()] = group
            }

            val mapping = HashMap<String, String>()

            // For each cloud folder in an alias group, every OTHER name of the group is a local alias of it.
            for (remoteName in remoteTopLevelNames.sorted()) {
                val group = nameToGroup[remoteName.lowercase()] ?: continue
                // The target is the cloud's own spelling. A sibling spelled exactly as in the table takes precedence.
                val tableName = group.first { it.equals(remoteName, ignoreCase = true) }
                if (remoteName != tableName && tableName in remoteTopLevelNames) continue
                for (alias in group) {
                    if (alias.equals(remoteName, ignoreCase = true)) continue
                    // Another cloud folder with the alias name is a distinct folder, not an alias.
                    if (alias in remoteTopLevelNames) continue
                    mapping[alias] = remoteName
                }
            }

            // user-dirs.dirs names not mapped yet. A locale name absent from the table finds its group by the XDG key
            // (XDG_PICTURES_DIR -> "pictures", XDG_PUBLICSHARE_DIR -> "public"), then maps to the cloud name of that group.
            for ((xdgKey, localName) in userDirsOverrides) {
                if (localName in mapping) continue          // already covered
                if (localName in remoteTopLevelNames) continue // IS the canonical
                val group: Set<String> = nameToGroup[localName.lowercase()]
                    ?: run {
                        if (!xdgKey.startsWith("XDG_") || !xdgKey.endsWith("_DIR")) return@run null
                        val keyHint = xdgKey.removePrefix("XDG_").removeSuffix("_DIR").lowercase().replace("publicshare", "public")
                        aliasGroups.firstOrNull { g -> g.any { it.lowercase() == keyHint } }
                    }
                    ?: continue
                // The cloud name of the same group is the canonical.
                val canonical = remoteTopLevelNames.firstOrNull { r ->
                    group.any { it.equals(r, ignoreCase = true) }
                } ?: continue
                mapping[localName] = canonical
            }

            return if (mapping.isEmpty()) NONE else XdgLocaleDirAliases(mapping)
        }

        /** Reads the real `~/.config/user-dirs.dirs`. */
        fun fromUserDirsFile(
            remoteTopLevelNames: Set<String>,
            userDirsPath: Path = Paths.get(
                System.getenv("HOME") ?: System.getProperty("user.home"),
                ".config", "user-dirs.dirs",
            ),
            aliasGroups: List<Set<String>> = XDG_ALIAS_GROUPS,
        ): XdgLocaleDirAliases =
            build(
                remoteTopLevelNames = remoteTopLevelNames,
                userDirsOverrides = parseUserDirsFile(userDirsPath),
                aliasGroups = aliasGroups,
            )
    }
}
