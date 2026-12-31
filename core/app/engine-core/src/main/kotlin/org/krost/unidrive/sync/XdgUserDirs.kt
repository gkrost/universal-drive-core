package org.krost.unidrive.sync

import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * XDG user-dir locale aliasing (archive#115).
 *
 * Standard XDG user folders (`Pictures`, `Documents`, …) are locale-aware on
 * the OS side: a German install calls the local folder `Bilder`, a Spanish
 * install calls it `Imágenes`, yet the cloud holds whichever name was first
 * created there (the "canonical" name).  Without alias resolution the
 * reconciler sees the locale-renamed local folder as a brand-new folder and
 * emits a `CreateRemoteFolder`, producing a duplicate parallel tree.
 *
 * [PairForming] matches such a folder to the cloud's once, and [FolderPairs] holds the result (#1835). Only top-level
 * folders are matched: a user folder is an immediate child of the sync root. The names and the user-dirs.dirs content
 * are passed in, so tests do not depend on the host.
 */

// ---------------------------------------------------------------------------
// Static well-known alias table
// ---------------------------------------------------------------------------

/**
 * Per-XDG-key set of well-known folder names across common locales (en / de /
 * es / fr / it / pt / nl / pl / ru).  Each set is the equivalence class for
 * that logical directory — any two names in the same set are aliases of one
 * another.
 *
 * Extend as needed; the set is closed under locale expansion at any time
 * without touching engine logic.
 */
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

// ---------------------------------------------------------------------------
// user-dirs.dirs parser
// ---------------------------------------------------------------------------

/**
 * Parse a `~/.config/user-dirs.dirs`-format file and return a map of
 * `XDG_*_DIR → unquoted folder name (basename only)`.
 *
 * Lines look like:
 * ```
 * XDG_PICTURES_DIR="$HOME/Bilder"
 * XDG_DOWNLOAD_DIR="$HOME/Downloads"
 * ```
 *
 * We extract the basename (last path component) and strip the quotes.
 * Lines starting with `#` and blank lines are ignored.
 *
 * Returns an empty map when the file does not exist or cannot be read.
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
                // Extract basename — the folder name relative to HOME.
                // Skip bare $HOME (no subdir) to avoid yielding the literal "$HOME".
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
        // A local infrastructure path, in clear on purpose (#1161 owner decision); cloud paths are hashed.
        LoggerFactory.getLogger("XdgUserDirs").warn("Could not parse user-dirs file {}: {}", path, e.message)
        emptyMap()
    }
}
