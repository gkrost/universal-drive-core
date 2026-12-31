package org.krost.unidrive.internxt

import org.krost.unidrive.internxt.model.InternxtCredentials

/**
 * One Internxt login for non-CLI consumers: stores credentials.json under [config.tokenPath] and returns them. Safe
 * concurrently for distinct token paths only. Throws what [AuthService.authenticate] throws.
 */
suspend fun authenticateInternxt(
    config: InternxtConfig,
    email: String,
    password: String,
    tfaCode: String? = null,
        // Test seam: the service the sign-in runs on.
    service: (InternxtConfig) -> AuthService = ::AuthService,
): InternxtCredentials =
    service(config).use { svc ->
        svc.initializeForSignIn()
        svc.authenticate(email, password, tfaCode)
    }
