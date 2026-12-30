package org.krost.unidrive.cli

import java.io.File
import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * The docs side of the runtime audits (gkrost/unidrive-cli#1028 item 17): `docs/dev/findings/jdk27-notes.md` collects
 * what the audits of 2026-11-07 found about JDK 27 (#444, its addendum #456, index #446), what the build does on 27,
 * and what is open. Four invariants:
 * - the notes exist and cite the two audits by number;
 * - every build-state claim the notes pin to a file holds against that file (a drift guard: when a pinned claim stops
 *   holding, the notes are updated in the same change as the build);
 * - the notes carry the three required sections (what the audits found / what the build does on 27 / what is open);
 * - the nightly's JDK 27 jobs run and count every night: a pinned literal also holds in a job that is always skipped (#1721).
 */
class Jdk27NotesDocTest {
    private val repoRoot = File("../../..").canonicalFile
    private val notes = File(repoRoot, "docs/dev/findings/jdk27-notes.md")

    private fun text(): String = notes.readText()

    @Test
    fun the_jdk27_notes_cite_the_audits_444_and_456() {
        assertTrue(notes.isFile, "${notes.path} exists (gkrost/unidrive-cli#1028 item 17)")
        val t = text()
        assertTrue(t.contains("#444"), "the notes cite audit #444")
        assertTrue(t.contains("#456"), "the notes cite audit addendum #456")
    }

    @Test
    fun every_pinned_build_claim_holds_against_the_build_files() {
        val section = text().substringAfter("## Build state on 27, pinned to the files").substringBefore("\n## ")
        val rows =
            section.lines()
                .filter { it.startsWith("| ") }
                .map { it.split("|") }
                .filter { cells -> cells.size >= 4 && cells[1].trim() != "Claim" && !cells[1].contains("---") }
                .map { cells ->
                    Triple(
                        cells[1].trim(),
                        Regex("`([^`]+)`").find(cells[2])?.groupValues?.get(1),
                        Regex("`([^`]+)`").find(cells[3])?.groupValues?.get(1),
                    )
                }
        assertTrue(rows.size >= 10, "the claim table was read (${rows.size} rows)")
        val broken =
            rows.mapNotNull { (claim, file, literal) ->
                if (file == null || literal == null) return@mapNotNull "$claim: row is not of the form | claim | `file` | `literal` |"
                val f = File(repoRoot, file).canonicalFile
                if (!f.path.startsWith(repoRoot.path)) return@mapNotNull "$claim: $file escapes the repository"
                if (!f.isFile) return@mapNotNull "$claim: $file does not exist"
                if (!f.readText().contains(literal)) return@mapNotNull "$claim: $file no longer contains `$literal`"
                null
            }
        assertTrue(broken.isEmpty(), "every pinned claim holds:\n${broken.joinToString("\n")}")
    }

    @Test
    fun the_nightly_jdk27_jobs_have_no_condition_and_can_turn_the_night_red() {
        val nightly = File(repoRoot, ".github/workflows/nightly.yml").readText()
        for ((job, literal) in listOf("check-runtime-jdk" to "-PunidriveTestJvm=27", "runtime-image" to ":app:cli:runtimeImage")) {
            assertTrue(nightly.contains("\n  $job:\n"), "nightly.yml has the job $job")
            val lines = nightly.substringAfter("\n  $job:\n").lines().takeWhile { it.isBlank() || it.startsWith("    ") }
            assertTrue(lines.any { literal in it }, "$job runs `$literal`")
            for (key in listOf("if:", "needs:", "continue-on-error:")) {
                assertTrue(lines.none { it.startsWith("    $key") }, "$job carries no job-level `$key`")
            }
        }
    }

    @Test
    fun the_notes_carry_the_found_built_and_open_sections() {
        val t = text()
        for (heading in listOf("## What the audits found", "## What the build does on 27", "## What is open")) {
            assertTrue(t.contains(heading), "the notes carry the section \"$heading\"")
        }
    }
}
