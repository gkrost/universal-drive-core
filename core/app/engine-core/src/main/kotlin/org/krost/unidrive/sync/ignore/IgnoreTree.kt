package org.krost.unidrive.sync.ignore

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import org.krost.unidrive.FrozenNames

/** Built-in ignore rules in git syntax. */
object IgnoreDefaults {
    const val OPERATIONAL_SOURCE = "operational"
    const val DEFAULT_SOURCE = "default"
    const val ACCOUNT_SOURCE = "account"

    /** Engine-owned folders at the sync root; checked first and never overridable. */
    val OPERATIONAL: List<String> = listOf("/" + FrozenNames.TRASH_DIR_NAME, "/" + FrozenNames.VERSIONS_DIR_NAME)

    const val OPERATIONAL_PREFIX = FrozenNames.OPERATIONAL_PREFIX

    /** Lowest-precedence content defaults; matches `SyncConfig.DEFAULT_EXCLUDE_PATTERNS`. */
    val CONTENT: List<String> =
        listOf(
            ".git", ".svn", ".hg", ".bzr",
            ".directory.lock", ".DS_Store", "._*", "Thumbs.db", "ehthumbs.db", "desktop.ini",
            "~\$*", "*.part", "*.crdownload", "*.swp", "*.swx", "*.tmp", "*${FrozenNames.STAGING_SUFFIX}", "*${FrozenNames.DOWNLOAD_STAGING_INFIX}*", "*~",
            // `Icon\r` doubles CR because the parser strips one trailing CR as a line ending.
            "ehthumbs_vista.db", "IconCache.db", "Thumbs.db:encryptable", "\$RECYCLE.BIN", "System Volume Information",
            ".~lock.*#", ".Spotlight-V100", ".Trashes", ".fseventsd", ".TemporaryItems", ".AppleDouble", "Icon\r\r",
        )
}

/** Ignore configuration for one sync root. */
data class IgnoreSettings(
    val honorGitignore: Boolean = false,
    val accountRules: List<String> = emptyList(),
    val contentDefaults: List<String> = IgnoreDefaults.CONTENT,
    val options: IgnoreOptions = IgnoreOptions(),
    val maxRuleFileBytes: Long = 1024L * 1024L,
    val maxCachedDirs: Int = 20_000,
)

/** Directory held back because its rule file could not be read ([IgnoreLayer.UNREADABLE]). */
data class HeldBackDir(
    val dir: String,
    val file: String,
    val reason: String,
)

enum class IgnoreLayer { OPERATIONAL, UNREADABLE, UNIDRIVE_IGNORE, GITIGNORE, ACCOUNT, DEFAULT }

/** Match verdict for one path, including the deciding rule and matched ancestor if any. */
data class IgnoreExplanation(
    val ignored: Boolean,
    val rule: IgnoreRule?,
    val layer: IgnoreLayer?,
    val decidedAt: String,
)

/** Problem reading a rule file; [heldBack] true means fail closed for that directory. */
data class IgnoreProblem(
    val file: String,
    val reason: String,
    val heldBack: Boolean,
)

/**
 * Discovery, layering, and caching over [IgnoreMatcher].
 * Precedence (highest first): operational, deepest rule file (`.unidrive.ignore` before `.gitignore`),
 * account rules, content defaults. Within a layer, last match wins; excluded ancestors block descendants.
 * Thread-safe; rule-file probes run outside the node monitor so cloud downloads do not block uploads.
 */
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

    private class Chain(
        val layers: List<IgnoreRules>,
        val matcher: IgnoreMatcher,
        val heldBack: IgnoreRule? = null,
    )

    private class DirNode {
        var statEpoch = -1L
        var forceReload = false
        var reloadGen = 0L

        var probes: List<RuleFileProbe> = emptyList()
        var layers: List<IgnoreRules> = emptyList()

        @Volatile var heldBack: IgnoreRule? = null
        var chain: Chain? = null
        var chainParent: Chain? = null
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
    private val rulesGeneration = AtomicLong(0)
    private val chainEpoch = AtomicLong(0)
    private val useClock = AtomicLong(0)
    private val trimming = AtomicBoolean(false)

    fun isIgnored(
        path: String,
        isDir: Boolean = false,
    ): Boolean = explain(path, isDir).ignored

    /** Returns the verdict for [path] (trailing `/` means directory), reporting the topmost excluded ancestor if any. */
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

    /** Verdict for [path] on its own, assuming ancestors are not excluded. */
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

    val generation: Long get() = rulesGeneration.get()

    fun refreshCached() {
        for (dir in nodes.keys) chain(dir)
    }

    fun revalidate() {
        source.newScan()
        statEpoch.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    fun invalidate(dir: String) {
        val node = nodes[dir.trim('/')] ?: return
        synchronized(node) {
            node.forceReload = true
            node.reloadGen++
        }
        rulesGeneration.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    fun invalidateAll() {
        source.newScan()
        nodes.clear()
        rulesGeneration.incrementAndGet()
        chainEpoch.incrementAndGet()
    }

    /** Directories currently held back by an unreadable rule file, sorted. */
    fun heldBack(): List<HeldBackDir> {
        val result = ArrayList<HeldBackDir>()
        for ((dir, node) in nodes) {
            if (node.heldBack == null) continue
            chain(dir)
            node.heldBack?.let { result.add(HeldBackDir(dir, it.source, it.text)) }
        }
        return result.sortedBy { it.dir }
    }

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

    // Evicts LRU non-held-back entries down to 7/8 of maxCachedDirs.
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
        // Probe outside the monitor so cloud downloads cannot block uploads.
        var probed = probesForRefresh(node, dir)
        var retries = 0
        while (true) {
            synchronized(node) {
                val taken = probed
                if (taken == null || taken.statEpoch == statEpoch.get() || retries >= MAX_PROBE_RETRIES) {
                    return finishChain(node, dir, parent, epoch, taken)
                }
                retries++
            }
            probed = probesForRefresh(node, dir)
        }
    }

    private fun finishChain(
        node: DirNode,
        dir: String,
        parent: Chain,
        epoch: Long,
        probed: Probes?,
    ): Chain {
        val changed = probed?.let { applyProbes(node, dir, it) } ?: false
        // Fail open for this call only; next call re-probes.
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

    private fun applyProbes(
        node: DirNode,
        dir: String,
        probed: Probes,
    ): Boolean {
        val epoch = probed.statEpoch
        if (node.reloadGen != probed.gen || epoch != statEpoch.get()) return false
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
