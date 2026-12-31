package org.krost.unidrive.sync

import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * XDG user-dir locale aliasing.
 *
 * A German install calls `Pictures` `Bilder`, while the cloud holds whichever name was created there first. [PairForming]
 * matches such a folder to the cloud's once, and [FolderPairs] holds the result (#1835). Only top-level folders are
 * matched. The names and the user-dirs.dirs content are passed in, so tests do not depend on the host.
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
