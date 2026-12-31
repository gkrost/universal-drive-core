package org.krost.unidrive.onedrive

import org.slf4j.Logger

/** Whether the granted [scope] string (space separated, bare or URL-qualified names) covers a webhook on OneDrive for Business. */
internal fun grantCoversWebhook(scope: String): Boolean =
    scope.split(' ').any { raw ->
        val name = raw.substringAfterLast('/')
        name.equals("Files.Read.All", ignoreCase = true) || name.equals("Files.ReadWrite.All", ignoreCase = true)
    }

/**
 * After a failed subscription creation: say why when the cause is the grant. A work or school webhook needs
 * Files.Read.All; a profile signed in before the webhook was switched on holds a narrower grant, and only a fresh
 * sign-in (after `logout`; `auth` alone keeps a valid token) asks for the wider one. Silent for a personal account,
 * a grant that covers it, and a token without a recorded scope.
 */
internal fun warnIfWebhookScopeMissing(
    config: OneDriveConfig,
    grantedScope: String?,
    profileName: String?,
    log: Logger,
) {
    if (!config.isWorkOrSchoolAuthority() || grantedScope == null || grantCoversWebhook(grantedScope)) return
    log.warn(
        "Webhook subscription needs the Graph scope Files.Read.All, which this sign-in did not grant; " +
            "sync falls back to polling. Drop the stored grant and sign in again to consent to it: `unidrive -p {} logout`, then `unidrive -p {} auth`",
        profileName ?: "<profile>",
        profileName ?: "<profile>",
    )
}
