package org.krost.unidrive.cli

import org.krost.unidrive.sync.BandwidthLimits
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.bandwidthLimits
import picocli.CommandLine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * gkrost/unidrive-cli#715: `daemon run --max-bandwidth-kib N` caps the daemon's own transfers, per account, and falls back
 * to the config's keys (KiB/s as well) when it is not given. The parse is picocli's (parseArgs, so
 * run() never fires); the fallback is [bandwidthLimits].
 */
class DaemonBandwidthFlagTest {
    private fun parseDaemonRun(vararg args: String): DaemonRunCommand {
        val parsed = CommandLine(Main()).parseArgs("daemon", "run", *args)
        val cmd = parsed.subcommand()?.subcommand()?.commandSpec()?.userObject() as? DaemonRunCommand
        return assertNotNull(cmd, "daemon run should parse")
    }

    @Test
    fun `the flag parses onto daemon run, beside the profile`() {
        val cmd = parseDaemonRun("--max-bandwidth-kib", "512", "work")
        assertEquals(512, cmd.maxBandwidthKib)
        assertEquals("work", cmd.profilePositional, "the flag's value is not taken for the profile")
        assertEquals(256, parseDaemonRun("--max-bandwidth-kib=256").maxBandwidthKib)
    }

    @Test
    fun `without the flag nothing is set on the command`() {
        assertNull(parseDaemonRun("work").maxBandwidthKib)
    }

    private fun limits(
        flag: Int?,
        general: String,
        own: String = "",
    ) = SyncConfig.parse("[general]\n$general\n[providers.work]\ntype = \"localfs\"\nmode = \"mount\"\n$own\n", "work").bandwidthLimits("work", flag)

    @Test
    fun `the flag wins over the config's keys, for both directions`() {
        val keys = "max_bandwidth_kbps = 2048\nmax_download_kbps = 4096"
        assertEquals(BandwidthLimits(100), limits(flag = 100, general = keys, own = "max_upload_kbps = 50"))
    }

    @Test
    fun `without the flag the config's keys apply`() {
        assertEquals(BandwidthLimits(2048), limits(flag = null, general = "max_bandwidth_kbps = 2048"))
        assertEquals(BandwidthLimits(2048, downloadKib = 4096), limits(flag = null, general = "max_bandwidth_kbps = 2048\nmax_download_kbps = 4096"))
    }

    @Test
    fun `a flag of 0 lifts the config's caps for this account`() {
        val lifted = limits(flag = 0, general = "max_bandwidth_kbps = 2048\nmax_upload_kbps = 64")
        assertEquals(listOf(null, null, null), listOf(lifted.shared, lifted.download, lifted.upload))
    }

    @Test
    fun `a shared key of 0 or below is no cap, not a crash at start`() {
        for (value in listOf(0, -5)) assertNull(limits(flag = null, general = "max_bandwidth_kbps = $value").download)
    }
}
