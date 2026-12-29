package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.charset.StandardCharsets
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Keeps a written source path in a tracked file pointing at a file that exists. Every `core/app/<module>/src/…` and
 * `core/providers/<provider>/src/…` literal, with or without the `core/`, in a document outside `docs/archive/`, a
 * Kotlin source, a baseline, a workflow or a script names a file of the tree; a path with `...` is an abbreviation and
 * no path. A file that moves between modules takes these references with it: one left behind reads as if the code were
 * still where it was (#1725). The files it reads are no input of the test task: run with `--rerun` after a change to one.
 */
class SourcePathGuardTest {
    private val scratch = TestScratch.directory("source-path-guard")

    @Test
    fun `every source path the tree names exists`() {
        val stale = stalePaths(repositoryRoot(), trackedOnly = true) { !it.startsWith("docs/archive/") }
        assertTrue(
            stale.isEmpty(),
            "Source paths that name no file; move them with the file or name the file that exists:\n" + stale.joinToString("\n"),
        )
    }

    @Test
    fun `a path that names its file passes, with and without the core prefix`() {
        val root =
            fixture(
                "core/app/$module/src/main/kotlin/p/A.kt" to "class A",
                "docs/design.md" to "See `core/app/$module/src/main/kotlin/p/A.kt` and the baseline.",
                "core/config/baseline.txt" to "app/$module/src/main/kotlin/p/A.kt 12",
            )
        assertEquals(emptyList(), stalePaths(root))
    }

    @Test
    fun `a path whose file moved is reported with the file and the line that name it`() {
        val root =
            fixture(
                "core/app/$module/src/main/kotlin/p/A.kt" to "class A",
                "docs/design.md" to "Old: `core/app/$gone/src/main/kotlin/p/A.kt`.\nAgain: `core/app/$gone/src/main/kotlin/p/A.kt`",
                "core/app/cli/src/test/kotlin/$reader" to "// $gone: see app/$gone/src/main/kotlin/p/A.kt",
            )
        assertEquals(
            listOf(
                "core/app/cli/src/test/kotlin/$reader:1: app/$gone/src/main/kotlin/p/A.kt",
                "docs/design.md:1: core/app/$gone/src/main/kotlin/p/A.kt",
                "docs/design.md:2: core/app/$gone/src/main/kotlin/p/A.kt",
            ),
            stalePaths(root),
        )
    }

    @Test
    fun `an abbreviated path is no path`() {
        val root = fixture("docs/design.md" to "`core/app/cli/.../RmCommand.kt` and `core/app/cli/src/main/kotlin/.../RmCommand.kt`")
        assertEquals(emptyList(), stalePaths(root))
    }

    @Test
    fun `the caller says which files are read`() {
        val root = fixture("docs/archive/plan.md" to "`core/app/$gone/src/main/kotlin/p/A.kt`")
        assertEquals(emptyList(), stalePaths(root) { !it.startsWith("docs/archive/") })
        assertEquals(1, stalePaths(root).size)
    }

    @Test
    fun `a file of a type that is not read is skipped`() {
        val root =
            fixture(
                "scripts/dev/test_x.py" to "\"core/app/$gone/src/main/kotlin/p/A.kt\"",
                "docs/picture.md.png" to "core/app/$gone/src/main/kotlin/p/A.kt",
            )
        assertEquals(emptyList(), stalePaths(root) { !it.startsWith("docs/archive/") })
    }

    @Test
    fun `the repository scan ignores untracked notes and reads tracked working files`() {
        val root = fixture(
            "tracked note.md" to "Moved: `app/$gone/src/main/kotlin/p/A.kt`",
            "local draft.md" to "Old: `app/$gone/src/main/kotlin/p/B.kt`",
        )
        git(root, "init", "-q")
        git(root, "add", "--", "tracked note.md")
        Files.writeString(root.resolve("tracked note.md"), "Moved: `app/$gone/src/main/kotlin/p/C.kt`")

        assertEquals(listOf("tracked note.md:1: app/$gone/src/main/kotlin/p/C.kt"), stalePaths(root, trackedOnly = true))
    }

    private fun git(root: Path, vararg args: String): String {
        val command = ProcessBuilder("git", *args).directory(root.toFile()).redirectError(ProcessBuilder.Redirect.INHERIT).start()
        val output = String(command.inputStream.readAllBytes(), StandardCharsets.UTF_8)
        check(command.waitFor() == 0) { "git ${args.joinToString(" ")} failed in $root" }
        return output
    }

    private fun fixture(vararg files: Pair<String, String>): Path {
        val root = Files.createTempDirectory(scratch, "fixture")
        files.forEach { (relative, text) ->
            val file = root.resolve(relative)
            Files.createDirectories(file.parent)
            Files.writeString(file, text)
        }
        return root
    }

    private fun repositoryRoot(): Path {
        var d: Path? = Path.of(System.getProperty("user.dir")).toAbsolutePath()
        while (d != null) {
            if (Files.exists(d.resolve("core/settings.gradle.kts")) && Files.isDirectory(d.resolve("scripts"))) return d
            d = d.parent
        }
        error("repository root not found above ${System.getProperty("user.dir")}")
    }

    // `<file>:<line>: <path>` for every source-path literal of the read text files under [root] that names no file,
    // in a fixed order whatever the file system's.
    private fun stalePaths(
        root: Path,
        trackedOnly: Boolean = false,
        read: (String) -> Boolean = { true },
    ): List<String> {
        val stale = mutableListOf<String>()

        fun inspect(relative: String) {
            if (relative.substringAfterLast('.') !in readExtensions || !read(relative)) return
            val file = root.resolve(relative)
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) return
            String(Files.readAllBytes(file), StandardCharsets.UTF_8).lineSequence().forEachIndexed { index, line ->
                sourcePath.findAll(line).map { it.value }.filterNot { "..." in it }.filterNot { names(root, it) }.forEach {
                    stale += "$relative:${index + 1}: $it"
                }
            }
        }

        if (trackedOnly) {
            git(root, "ls-files", "-z").split('\u0000').filter { it.isNotEmpty() }.forEach(::inspect)
        } else {
            Files.walkFileTree(
                root,
                object : SimpleFileVisitor<Path>() {
                    override fun preVisitDirectory(
                        dir: Path,
                        attrs: BasicFileAttributes,
                    ): FileVisitResult =
                        if (dir != root && dir.fileName.toString() in skippedDirectories) FileVisitResult.SKIP_SUBTREE else FileVisitResult.CONTINUE

                    override fun visitFile(
                        file: Path,
                        attrs: BasicFileAttributes,
                    ): FileVisitResult {
                        inspect(root.relativize(file).toString().replace('\\', '/'))
                        return FileVisitResult.CONTINUE
                    }
                },
            )
        }
        return stale.sorted()
    }

    private fun names(
        root: Path,
        literal: String,
    ): Boolean =
        Files.isRegularFile(root.resolve(literal)) ||
            (!literal.startsWith("core/") && Files.isRegularFile(root.resolve("core").resolve(literal)))

    // A source path as it is written, from the module directory up (`app/cli/src/main/kotlin/…/Main.kt`,
    // `providers/onedrive/src/test/…`), each with or without `core/`; the same words inside a longer name are no path.
    private val sourcePath =
        Regex("""(?<![A-Za-z0-9_./-])(?:core/)?(?:app|providers)/[A-Za-z0-9_.-]+/src/[A-Za-z0-9_-]+/(?:[A-Za-z0-9_.-]+/)*[A-Za-z0-9_.-]+\.[A-Za-z0-9]{1,8}""")
    private val readExtensions = setOf("md", "kt", "kts", "txt", "yml", "yaml", "sh", "ps1")
    private val skippedDirectories = setOf(".git", ".gradle", ".kotlin", "build", "node_modules", ".claude", ".zcode")

    private companion object {
        // Template variables: written into this source as `$module`, they keep the guard from reading its own fixtures.
        const val module = "a"
        const val gone = "gone"
        const val reader = "Reader.kt"
    }
}
