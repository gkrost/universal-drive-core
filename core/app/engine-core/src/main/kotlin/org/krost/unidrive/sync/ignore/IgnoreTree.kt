package org.krost.unidrive.sync.ignore

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import org.krost.unidrive.FrozenNames

/** The built-in rules, in git syntax. */
object IgnoreDefaults {
    const val OPERATIONAL_SOURCE = "operational"
    const val DEFAULT_SOURCE = "default"
    const val ACCOUNT_SOURCE = "account"

    /**
     * The engine's own folders at the sync root. Checked before everything else: no rule can re-include them. Every
     * one starts with [OPERATIONAL_PREFIX], so other paths skip the check.
     */
    val OPERATIONAL: List<String> = listOf("/" + FrozenNames.TRASH_DIR_NAME, "/" + FrozenNames.VERSIONS_DIR_NAME)

    const val OPERATIONAL_PREFIX = FrozenNames.OPERATIONAL_PREFIX

    /**
     * Content defaults, the lowest layer: any rule of the account or of a rule file overrides them (`!.git`).
     * Version-control metadata (directories, and the `.git` file of a worktree or submodule), then desktop, OS and editor
     * junk. The same set as [org.krost.unidrive.sync.SyncConfig.DEFAULT_EXCLUDE_PATTERNS] in git syntax; IgnoreTreeTest
     * asserts they name the same set.
     */
    val CONTENT: List<String> =
        listOf(
            ".git", ".svn", ".hg", ".bzr",
            ".directory.lock", ".DS_Store", "._*", "Thumbs.db", "ehthumbs.db", "desktop.ini",
            "~\$*", "*.part", "*.crdownload", "*.swp", "*.swx", "*.tmp", "*${FrozenNames.STAGING_SUFFIX}", "*${FrozenNames.DOWNLOAD_STAGING_INFIX}*", "*~",
            // Windows shell caches and volume folders, LibreOffice locks, macOS volume metadata. `Icon\r` (a folder's
            // custom icon) is written with its CR doubled: the parser strips one trailing CR as a line ending.
            "ehthumbs_vista.db", "IconCache.db", "Thumbs.db:encryptable", "\$RECYCLE.BIN", "System Volume Information",
            ".~lock.*#", ".Spotlight-V100", ".Trashes", ".fseventsd", ".TemporaryItems", ".AppleDouble", "Icon\r\r",
        )
}

/**
 * How the rules of one sync root are put together.
 *
 * @property honorGitignore also read `.gitignore` files (per account, off by default).
 * @property accountRules the account's own rules, git syntax, one per entry, applied at the sync root.
 * @property contentDefaults the built-in content defaults ([IgnoreDefaults.CONTENT]).
 * @property options case folding and NFC, for every layer.
 * @property maxRuleFileBytes a larger rule file is not read; everything below its directory is held back.
 * @property maxCachedDirs the most directories whose rule files are kept in memory. Past it the least recently used
 *   are forgotten (and probed again at their next use); a held-back directory is never forgotten.
 */
data class IgnoreSettings(
    val honorGitignore: Boolean = false,
    val accountRules: List<String> = emptyList(),
    val contentDefaults: List<String> = IgnoreDefaults.CONTENT,
    val options: IgnoreOptions = IgnoreOptions(),
    val maxRuleFileBytes: Long = 1024L * 1024L,
    val maxCachedDirs: Int = 20_000,
)

/**
 * A directory whose contents are held back because its rule file could not be read ([IgnoreLayer.UNREADABLE]).
 *
 * @property dir the directory, relative to the sync root ("" for the root).
 * @property file the rule file, relative to the sync root.
 */
data class HeldBackDir(
    val dir: String,
    val file: String,
    val reason: String,
)

/** Where the deciding rule came from, lowest precedence last. */
enum class IgnoreLayer { OPERATIONAL, UNREADABLE, UNIDRIVE_IGNORE, GITIGNORE, ACCOUNT, DEFAULT }

/**
 * The answer for one path.
 *
 * @property rule the deciding rule; its [IgnoreRule.source] is the rule file's path relative to the sync root, or
 *   [IgnoreDefaults.DEFAULT_SOURCE], [IgnoreDefaults.ACCOUNT_SOURCE], [IgnoreDefaults.OPERATIONAL_SOURCE]. Null
 *   when no rule matched. For an unreadable rule file it is that file with line 0.
 * @property layer the layer of [rule], null with it.
 * @property decidedAt the path the rule matched: the queried path, or an excluded ancestor directory.
 */
data class IgnoreExplanation(
    val ignored: Boolean,
    val rule: IgnoreRule?,
    val layer: IgnoreLayer?,
    val decidedAt: String,
)

/**
 * A rule file that could not be used. Reported once per state of the file (again only after it changed).
 *
 * @property heldBack true: everything below its directory is ignored until it is readable (fail closed); false:
 *   it is treated as absent (a symbolic link, as git does).
 */
data class IgnoreProblem(
    val file: String,
    val reason: String,
    val heldBack: Boolean,
)

/**
 * The ignore rules of one sync root: discovery, layering and caching over [IgnoreMatcher].
 *
 * Precedence, highest first (docs/dev/specs/ignore-layering-design.md):
 *  1. operational rules ([IgnoreDefaults.OPERATIONAL]), never overridable;
 *  2. rule files, the deepest directory first; in one directory `.unidrive.ignore` before `.gitignore`;
 *  3. the account's rules ([IgnoreSettings.accountRules]);
 *  4. the content defaults ([IgnoreSettings.contentDefaults]).
 *
 * Within a layer the last matching rule decides, and a path below an excluded directory is excluded whatever a
 * rule says about the path itself (git's re-include limit): that is why a rule file inside an excluded directory is
 * never read.
 *
  * Caching: a directory's rule files are probed once per scan and parsed once per change of their stamp (size and
  * modification time). [revalidate] starts a new scan, [invalidate] forces one directory to be read again (for a change
  * the stamp cannot see). Thread-safe, and no monitor is held while a rule file is probed: a probe of a cloud rule file
  * waits for its transfer, and an upload holding a permit must not queue behind that wait on the directory's monitor.
 */
// One cache of rule files: the probe, apply, chain and trim steps of a directory belong together.
@Suppress("TooManyFunctions")
class IgnoreTree(
    private val source: IgnoreFileSource,
    val settings: IgnoreSettings = IgnoreSettings(),
    private val onProblem: (IgnoreProblem) -> Unit = {},
) {
    companion object {
        const val UNIDRIVE_FILE = IgnoreRules.DEFAULT_SOURCE
        const val GIT_FILE = ".gitignore"
        private const val TRIM_SLACK_DIVISOR = 8
        private const val MAX_PROBE_RETRIES = 3
    }

    init {
        require(settings.maxCachedDirs >= 1) { "maxCachedDirs must be at least 1, got ${settings.maxCachedDirs}" }
    }

    /** The layers that apply below one directory, and whether that directory's rule files hold everything back. */
    private class Chain(
        val layers: List<IgnoreRules>,
        val matcher: IgnoreMatcher,
        val heldBack: IgnoreRule? = null,
    )

    private class DirNode {
        var statEpoch = -1L
        var forceReload = false

        /** Bumped by [invalidate]; a refresh whose probes raced one applies nothing and probes again at the next use. */
        var reloadGen = 0L

        var probes: List<RuleFileProbe> = emptyList()
        var layers: List<IgnoreRules> = emptyList()

        @Volatile var heldBack: IgnoreRule? = null
        var chain: Chain? = null
        var chainParent: Chain? = null

        /** This refresh saw a rule file the listing has not decided. The chain must not be memoised. */
        var listingUndecided = false

        @Volatile var memo: Chain? = null

        @Volatile var memoEpoch = -1L

        @Volatile var lastUsed = 0L
    }

    private val fileNames = if (settings.honorGitignore) listOf(UNIDRIVE_FILE, GIT_FILE) else listOf(UNIDRIVE_FILE)
    private val operational = IgnoreMatcher(listOf(parse(IgnoreDefaults.OPERATIONAL, IgnoreDefaults.OPERATIONAL_SOURCE)))
    private val base: Chain =
        listOf(
            parse(settings.accountRules, IgnoreDefaults.ACCOUNT_SOURCE),
            parse(settings.contentDefaults, IgnoreDefaults.DEFAULT_SOURCE),
        ).let { Chain(it, IgnoreMatcher(it)) }
    private val nodes = ConcurrentHashMap<String, DirNode>()
    private val statEpoch = AtomicLong(0)

    // Bumped whenever a verdict may have changed (a rule file read with other rules, or invalidated), so a reader of
    // verdicts need not ask every path again.
    private val rulesGeneration = AtomicLong(0)
    private val chainEpoch = AtomicLong(0)
    private val useClock = AtomicLong(0)
    private val trimming = AtomicBoolean(false)

    /** True when [path] is excluded, directly or through an excluded ancestor directory. */
    fun isIgnored(
        path: String,
        isDir: Boolean = false,
    ): Boolean = explain(path, isDir).ignored

    /**
     * The verdict for [path] (relative to the sync root; a trailing `/` means directory). For a path below an
     * excluded directory it is the topmost excluded ancestor's rule, like `git check-ignore -v`.
     */
    fun explain(
        path: String,
        isDir: Boolean = false,
    ): IgnoreExplanation {
        if (path.isEmpty() || path == "/") return IgnoreExplanation(false, null, null, "")
        if (path.startsWith(IgnoreDefaults.OPERATIONAL_PREFIX, ignoreCase = true)) {
            val op = operational.explain(path, isDir)
            if (op.ignored) return wrap(op)
        }
        val p = path.removeSuffix("/")
        val dir = isDir || path.endsWith("/")
        var chain = chainFor("", base, chainEpoch.get())
        var start = 0
        while (true) {
            val slash = p.indexOf('/', start)
            val entry = if (slash < 0) p else p.substring(0, slash)
            chain.heldBack?.let { return IgnoreExplanation(true, it, IgnoreLayer.UNREADABLE, entry) }
            if (slash < 0) return wrap(chain.matcher.explainEntry(p, dir))
            val v = chain.matcher.explainEntry(entry, true)
            if (v.ignored) return wrap(v)
            chain = chainFor(entry, chain, chainEpoch.get())
            start = slash + 1
        }
    }

    /**
     * The verdict for the entry [path] on its own, assuming its ancestor directories are not excluded: what a walker
     * that does not descend into excluded directories asks for each entry it meets.
     */
    fun explainEntry(
        path: String,
        isDir: Boolean = false,
    ): IgnoreExplanation {
        if (path.isEmpty() || path == "/") return IgnoreExplanation(false, null, null, "")
        if (path.startsWith(IgnoreDefaults.OPERATIONAL_PREFIX, ignoreCase = true)) {
            val op = operational.explainEntry(path, isDir)
            if (op.ignored) return wrap(op)
        }
        val p = path.removeSuffix("/")
        val chain = chain(p.substringBeforeLast('/', ""))
        chain.heldBack?.let { return IgnoreExplanation(true, it, IgnoreLayer.UNREADABLE, p) }
        return wrap(chain.matcher.explainEntry(path, isDir))
    }

    /** Changes whenever a verdict may differ from the one before; see [refreshCached]. */
    val generation: Long get() = rulesGeneration.get()

    /** Probes the rule files of every directory in memory that a scan started since ([revalidate]) has not yet probed. */
    fun refreshCached() {
        for (dir in nodes.keys) chain(dir)
    }

    /** Starts a new scan: every rule file's stamp is checked again at its next use. */
    fun revalidate() {
        source.newScan()
        statEpoch.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    /** Reads the rule files of [dir] (relative to the sync root, "" for the root) again at their next use. */
    fun invalidate(dir: String) {
        val node = nodes[dir.trim('/')] ?: return
        synchronized(node) {
            node.forceReload = true
            node.reloadGen++
        }
        rulesGeneration.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    /** Forgets every rule file read so far. */
    fun invalidateAll() {
        source.newScan()
        nodes.clear()
        rulesGeneration.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    /**
     * The directories held back now by a rule file that could not be read, sorted. Each one's rule files are probed
     * again first when a scan started since ([revalidate]): a file that became readable releases its directory.
     */
    fun heldBack(): List<HeldBackDir> {
        val result = ArrayList<HeldBackDir>()
        for ((dir, node) in nodes) {
            if (node.heldBack == null) continue
            chain(dir)
            node.heldBack?.let { result.add(HeldBackDir(dir, it.source, it.text)) }
        }
        return result.sortedBy { it.dir }
    }

    /** How many directories' rule files are in memory now (at most [IgnoreSettings.maxCachedDirs] after a trim). */
    internal val cachedDirs: Int get() = nodes.size

    private fun chain(dir: String): Chain {
        val epoch = chainEpoch.get()
        nodes[dir]?.let { n ->
            if (n.memoEpoch == epoch) {
                n.memo?.let {
                    n.lastUsed = useClock.incrementAndGet()
                    return it
                }
            }
        }
        val parent = if (dir.isEmpty()) base else chain(dir.substringBeforeLast('/', ""))
        return chainFor(dir, parent, epoch)
    }

    /**
     * Keeps the cache within [IgnoreSettings.maxCachedDirs]: past it, the least recently used directories are
     * forgotten down to seven eighths of the cap, so a trim runs once per many new directories. A held-back directory
     * stays (it is what `heldBack` reports). A forgotten directory is probed and parsed again at its next use; the
     * chains are rebuilt, since one may have been built over a forgotten one.
     */
    private fun trimIfNeeded() {
        val cap = settings.maxCachedDirs
        if (nodes.size <= cap || !trimming.compareAndSet(false, true)) return
        try {
            var excess = nodes.size - (cap - cap / TRIM_SLACK_DIVISOR)
            val oldestFirst = nodes.entries.filter { it.value.heldBack == null }.sortedBy { it.value.lastUsed }
            for ((dir, node) in oldestFirst) {
                if (excess <= 0) break
                if (nodes.remove(dir, node)) excess--
            }
            chainEpoch.incrementAndGet()
        } finally {
            trimming.set(false)
        }
    }

    /** The chain below [dir], whose parent directory's chain is [parent]. */
    private fun chainFor(
        dir: String,
        parent: Chain,
        epoch: Long,
    ): Chain {
        var created = false
        val node =
            nodes.computeIfAbsent(dir) {
                created = true
                DirNode()
            }
        node.lastUsed = useClock.incrementAndGet()
        if (created) trimIfNeeded()
        if (node.memoEpoch == epoch && node.chainParent === parent) node.memo?.let { return it }
        // The probes run outside the monitor (probesForRefresh), so a probe waiting for a transfer permit holds no lock
        // that a permit-holding upload of this folder could need. Only the load and the node's state, neither of which
        // waits for the cloud, run under it.
        var probed = probesForRefresh(node, dir)
        var retries = 0
        while (true) {
            synchronized(node) {
                // A scan that started while the probes ran makes them stale and applyProbes would refuse them: probe
                // again outside the monitor (null when another thread answered meanwhile). Bounded; past it the call
                // goes on without them and the next use probes.
                val taken = probed
                if (taken == null || taken.statEpoch == statEpoch.get() || retries >= MAX_PROBE_RETRIES) {
                    return finishChain(node, dir, parent, epoch, taken)
                }
                retries++
            }
            probed = probesForRefresh(node, dir)
        }
    }

    /** The rest of [chainFor], under the node's monitor: applies [probed] and builds or reuses the node's chain. */
    private fun finishChain(
        node: DirNode,
        dir: String,
        parent: Chain,
        epoch: Long,
        probed: Probes?,
    ): Chain {
        val changed = probed?.let { applyProbes(node, dir, it) } ?: false
        // Fail open for this call only. The next explain probes again, so a rule file that shows up later
        // in the same pass still holds the directory back.
        if (node.listingUndecided) return parent
        var c = node.chain
        if (changed || c == null || node.chainParent !== parent) {
            val held = node.heldBack
            c =
                when {
                    held != null -> Chain(parent.layers, parent.matcher, held)
                    node.layers.isEmpty() -> parent
                    else -> (node.layers + parent.layers).let { Chain(it, IgnoreMatcher(it)) }
                }
            node.chain = c
            node.chainParent = parent
        }
        node.memo = c
        node.memoEpoch = epoch
        return c
    }

    /**
     * The rule-file probes of [dir] for the next [applyProbes], taken outside the node's monitor: a cloud probe waits for
     * its transfer ([CloudRuleFiles.probe]), and a monitor held across it would serialize a permit-holding upload of the
     * folder behind it. Null when the node's rule files were read at this scan already. An [invalidate] that lands while
     * the probes run is answered by the next use, not by these.
     */
    private fun probesForRefresh(
        node: DirNode,
        dir: String,
    ): Probes? {
        val gen: Long
        val scan: Long
        synchronized(node) {
            scan = statEpoch.get()
            if (node.statEpoch == scan && !node.forceReload) return null
            gen = node.reloadGen
        }
        val paths = fileNames.map { if (dir.isEmpty()) it else "$dir/$it" }
        return Probes(gen, scan, paths.map { source.probe(it) })
    }

    private class Probes(
        val gen: Long,
        val statEpoch: Long,
        val probes: List<RuleFileProbe>,
    )

    /** Applies the probes [probesForRefresh] took. Runs under the node's monitor. True when its rules changed. */
    private fun applyProbes(
        node: DirNode,
        dir: String,
        probed: Probes,
    ): Boolean {
        val epoch = probed.statEpoch
        // An invalidate while the probes ran makes them stale: the next use probes again. So does a scan that started
        // meanwhile: they would be stamped with an epoch they did not observe.
        if (node.reloadGen != probed.gen || epoch != statEpoch.get()) return false
        // Another thread's probes may have answered for this node while these ran: its answer stands.
        if (node.statEpoch == epoch && !node.forceReload) return false
        val paths = fileNames.map { if (dir.isEmpty()) it else "$dir/$it" }
        val probes = probed.probes
        if (probes.any { it is RuleFileProbe.Undecided }) {
            node.listingUndecided = true
            node.forceReload = true
            return false
        }
        node.listingUndecided = false
        val unchanged = !node.forceReload && probes == node.probes
        node.statEpoch = epoch
        node.forceReload = false
        if (unchanged) return false
        val layers = ArrayList<IgnoreRules>()
        var held: IgnoreRule? = null
        val seen = ArrayList<RuleFileProbe>()
        for ((i, probe) in probes.withIndex()) {
            val loaded = load(paths[i], dir, probe)
            seen.add(loaded.probe)
            loaded.rules?.let { layers.add(it) }
            if (held == null) held = loaded.heldBack
        }
        node.probes = seen
        node.layers = layers
        node.heldBack = held
        rulesGeneration.incrementAndGet()
        return true
    }

    private class Loaded(
        val probe: RuleFileProbe,
        val rules: IgnoreRules? = null,
        val heldBack: IgnoreRule? = null,
    )

    private fun load(
        path: String,
        dir: String,
        probe: RuleFileProbe,
    ): Loaded =
        when (probe) {
            RuleFileProbe.Absent -> Loaded(probe)
            RuleFileProbe.Undecided -> Loaded(RuleFileProbe.Absent)
            is RuleFileProbe.NotFollowed -> {
                onProblem(IgnoreProblem(path, probe.reason, heldBack = false))
                Loaded(probe)
            }
            is RuleFileProbe.Unreadable -> hold(path, probe, probe.reason)
            is RuleFileProbe.Present -> {
                val bytes =
                    try {
                        source.read(path, settings.maxRuleFileBytes)
                    } catch (ignored: NoSuchFileException) {
                        // Removed since the probe: absent, and probed again at the next scan.
                        return Loaded(RuleFileProbe.Absent)
                    } catch (e: IOException) {
                        return hold(path, probe, e.toString())
                    }
                if (bytes == null) {
                    hold(path, probe, "larger than ${settings.maxRuleFileBytes} bytes")
                } else {
                    Loaded(probe, IgnoreRules.parse(String(bytes, Charsets.UTF_8), source = path, base = dir, options = settings.options))
                }
            }
        }

    private fun hold(
        path: String,
        probe: RuleFileProbe,
        reason: String,
    ): Loaded {
        onProblem(IgnoreProblem(path, reason, heldBack = true))
        return Loaded(probe, heldBack = IgnoreRule(path, 0, reason, negated = false, dirOnly = false))
    }

    private fun parse(
        lines: List<String>,
        source: String,
    ): IgnoreRules = IgnoreRules.parse(lines.joinToString("\n"), source = source, options = settings.options)
}

/** The tree's answer for a verdict of the matcher: the layer is named after the rule's source. */
private fun wrap(v: IgnoreVerdict): IgnoreExplanation {
    val r = v.rule ?: return IgnoreExplanation(v.ignored, null, null, v.decidedAt)
    val layer =
        when (r.source) {
            IgnoreDefaults.OPERATIONAL_SOURCE -> IgnoreLayer.OPERATIONAL
            IgnoreDefaults.DEFAULT_SOURCE -> IgnoreLayer.DEFAULT
            IgnoreDefaults.ACCOUNT_SOURCE -> IgnoreLayer.ACCOUNT
            else -> if (r.source.endsWith(IgnoreTree.GIT_FILE)) IgnoreLayer.GITIGNORE else IgnoreLayer.UNIDRIVE_IGNORE
        }
    return IgnoreExplanation(v.ignored, r, layer, v.decidedAt)
}
