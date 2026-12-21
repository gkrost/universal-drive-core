package org.krost.unidrive.cli

import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.auth.CredentialSeal
import org.krost.unidrive.auth.KeyedCredentialProtector
import org.krost.unidrive.io.VAULT_PASSPHRASE_ENV
import org.krost.unidrive.s3.S3Provider
import org.krost.unidrive.sync.ConfigSecretSeal
import org.krost.unidrive.sync.ConfigSecrets
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.Vault
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #1392: a one-shot command skips the vault read when the profile has no vaulted fields
 * ([Main.profileNeedsVaultedFields] false, the daemon start gate's verdict), while a profile with a
 * vaulted field, a sealed credential file or a sealed config secret still opens the vault, and a wrong
 * or missing passphrase is refused exactly as before. `vault.enc` exists in every test and holds
 * another profile's entry; no provider call is made beyond the construction under test.
 */
class OneShotVaultSkipTest {
    private val dir: Path = TestScratch.directory("one-shot-vault-skip")
    private val configPath: Path = dir.resolve("config.toml")
    private val pass = "one-shot-vault-pass-123"
    private var passphraseAsked = 0
    private val originalEnv = LifecycleHooks.env

    @BeforeTest
    fun setUp() {
        CredentialSeal.clear()
        LifecycleHooks.env = { null }
    }

    @AfterTest
    fun tearDown() {
        CredentialSeal.clear()
        LifecycleHooks.env = originalEnv
    }

    /** A one-shot process: `--json` semantics (refusals throw), the env the only passphrase source, counted. */
    private fun oneShotMain(
        passphrase: String?,
        locked: Boolean = false,
        nonInteractive: Boolean = true,
    ): Main =
        Main().apply {
            configDir = dir.toString()
            this.nonInteractive = nonInteractive
            daemonVaultLocked = locked
            passphraseSourcesFactory = {
                PassphraseSources(
                    env = { name -> if (name == VAULT_PASSPHRASE_ENV) passphrase.also { if (it != null) passphraseAsked++ } else null },
                    consolePresent = { false },
                    consoleRead = { null },
                )
            }
        }

    /** A vault holding another profile's entry only, as `vault init` + a foreign `vault add` leave it. */
    private fun vaultOfAnotherProfile(): Vault {
        val vault = Vault(dir.resolve("vault.enc"))
        vault.init(pass.toCharArray())
        vault.write(pass.toCharArray(), mapOf("other" to mapOf("password" to "another-profiles-secret")))
        return vault
    }

    private fun writeS3Config(withSecret: Boolean) {
        Files.writeString(
            configPath,
            "[general]\ndefault_profile = \"bench\"\n\n[providers.bench]\ntype = \"s3\"\nmode = \"mount\"\n" +
                "bucket = \"bench-bucket\"\naccess_key_id = \"AKIDEXAMPLE123456\"\n" +
                if (withSecret) "secret_access_key = \"config-s3-secret\"\n" else "",
        )
    }

    // #1392: the skip. On the code before the gate this fails: loadVaultData runs PBKDF2 and refuses
    // (vault_passphrase_required) because no source answers, although the profile needs nothing vaulted.
    @Test
    fun `a one-shot provider build for a profile with no vaulted fields succeeds while vault enc waits locked`() {
        vaultOfAnotherProfile()
        writeS3Config(withSecret = true)

        val provider = oneShotMain(passphrase = null).createProvider()

        val s3 = assertIs<S3Provider>(provider)
        assertEquals("AKIDEXAMPLE123456", s3.config.accessKey)
        assertEquals("config-s3-secret", s3.config.secretKey)
        assertEquals(0, passphraseAsked, "no passphrase source was asked")
        assertNull(CredentialSeal.current())
        provider.close()
    }

    // The skip must not over-skip: a required field the config lacks still comes out of the vault.
    // Red if the gate ever skips a profile that profileNeedsVaultedFields calls vault-dependent.
    @Test
    fun `a one-shot provider build still supplies a secret that only the vault holds`() {
        vaultOfAnotherProfile().write(pass.toCharArray(), mapOf("bench" to mapOf("secret_access_key" to "vault-only-secret")))
        writeS3Config(withSecret = false)

        val provider = oneShotMain(passphrase = pass).createProvider()

        assertEquals("vault-only-secret", assertIs<S3Provider>(provider).config.secretKey)
        assertEquals(1, passphraseAsked, "the vault was read for the vaulted field")
        provider.close()
    }

    // #797: a sealed credentials.json keeps the profile dependent on the vault, and a wrong passphrase
    // is refused exactly as on the code without the gate. Red if needsCredentialSeal stops gating the read.
    @Test
    fun `a sealed credentials file forces the one-shot vault open and a wrong passphrase is refused`() {
        vaultOfAnotherProfile()
        val profileDir = Files.createDirectories(dir.resolve("ix"))
        Files.writeString(profileDir.resolve("credentials.json"), KeyedCredentialProtector.PREFIX + "c2VhbGVk")
        Files.writeString(configPath, "[general]\ndefault_profile = \"ix\"\n\n[providers.ix]\ntype = \"internxt\"\nmode = \"mount\"\n")

        val e = assertFailsWith<LifecycleError> { oneShotMain(passphrase = "not-the-vault-passphrase").createProvider() }

        assertEquals("vault_wrong_passphrase", e.token)
        assertEquals(1, passphraseAsked, "the sealed file forced the vault open")
    }

    // #859: a config secret field sealed under the vault key forces the read, and the value decodes
    // under the seal key the read installs. The provider (Internxt) declares no required vault prompts,
    // so the sealed-field check is the only trigger the field has. Red if hasSealedSecretField stops
    // gating the read.
    @Test
    fun `a sealed config secret field forces the one-shot vault open and decodes under the installed seal key`() {
        val vault = Vault(dir.resolve("vault.enc"))
        vault.init(pass.toCharArray())
        vault.write(pass.toCharArray(), withCredentialSeal(vault.read(pass.toCharArray()), enabled = true))
        installCredentialSeal(vault.read(pass.toCharArray()))
        Files.writeString(
            configPath,
            "[general]\ndefault_profile = \"ix\"\n\n[providers.ix]\ntype = \"internxt\"\nmode = \"mount\"\n" +
                "password = \"plain-internxt-password\"\n",
        )
        // The at-rest rewrite the daemon's start would do: the plaintext secret field sealed in place.
        Files.writeString(configPath, ConfigSecrets.protectText(Files.readString(configPath), configPath, ConfigSecretSeal.defaultProtector()))
        CredentialSeal.clear()
        assertTrue(Files.readString(configPath).contains(KeyedCredentialProtector.PREFIX), "the setup sealed the field")

        val provider = oneShotMain(passphrase = pass).createProvider()

        assertEquals(1, passphraseAsked, "the sealed config field forced the vault open")
        assertEquals(true, CredentialSeal.current()?.enabled)
        provider.close()
    }

    // issue#786/#859: an undecodable protected value throws naming profile and field, and is never
    // silently replaced by the vault's copy (the vault below holds one for the very field).
    @Test
    fun `an undecodable protected config value throws naming the field and is never replaced by the vaults copy`() {
        vaultOfAnotherProfile().write(pass.toCharArray(), mapOf("bench" to mapOf("access_key_id" to "vault-copy-access-key")))
        writeS3Config(withSecret = true)
        val rp = RawProvider(type = "s3", bucket = "bench-bucket", access_key_id = "unidrive-dpapi-v1:AAAA", secret_access_key = "config-s3-secret")

        val e =
            assertFailsWith<CredentialProtectionException> {
                oneShotMain(passphrase = pass).createProviderFor(ProfileInfo("bench", "s3", dir, rp), dir.resolve("bench"))
            }

        val message = e.message.orEmpty()
        assertTrue(message.contains("access_key_id") && message.contains("'bench'"), message)
        assertEquals(1, passphraseAsked, "the required-field check read the vault before the decode refused")
    }

    // The daemon's gate (Main.checkCredentialHealth) keeps its verdicts: the vault for a dependent
    // profile, a locked refusal instead of an exit, and an independent profile runs without the vault.
    // Red if the merge stops consulting profileNeedsVaultedFields (a locked daemon would then miss its refusal).
    @Test
    fun `the daemon gate keeps reading the vault for a profile that needs it and keeps a locked refusal for it`() {
        vaultOfAnotherProfile().write(pass.toCharArray(), mapOf("bench" to mapOf("secret_access_key" to "vault-only-secret")))
        val dependent = ProfileInfo("bench", "s3", dir, RawProvider(type = "s3", bucket = "bench-bucket", access_key_id = "AKIDEXAMPLE123456"))
        val independent =
            ProfileInfo(
                "bench", "s3", dir,
                RawProvider(type = "s3", bucket = "bench-bucket", access_key_id = "AKIDEXAMPLE123456", secret_access_key = "config-s3-secret"),
            )

        assertIs<CredentialHealth.Ok>(oneShotMain(passphrase = pass).checkCredentialHealth(dependent, dir.resolve("bench"), useVault = true))
        assertEquals(1, passphraseAsked, "the daemon's gate read the vault for the dependent profile")

        val locked =
            assertFailsWith<VaultLockedException> {
                oneShotMain(passphrase = null, locked = true, nonInteractive = false).checkCredentialHealth(dependent, dir.resolve("bench"), useVault = true)
            }
        assertTrue(locked.message.orEmpty().contains("vault.unlock"), locked.message)

        assertIs<CredentialHealth.Ok>(oneShotMain(passphrase = null, locked = true).checkCredentialHealth(independent, dir.resolve("bench"), useVault = true))
        assertEquals(1, passphraseAsked, "the independent profile ran without the vault")
    }
}
