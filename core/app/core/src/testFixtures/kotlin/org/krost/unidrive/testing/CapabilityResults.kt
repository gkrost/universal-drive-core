package org.krost.unidrive.testing

import org.krost.unidrive.CapabilityResult

/**
 * The value of a [CapabilityResult.Success], for a test that expects the provider to serve the verb: an
 * [CapabilityResult.Unsupported] answer fails the test with the capability and the reason it names.
 */
fun <T> CapabilityResult<T>.served(): T =
    when (this) {
        is CapabilityResult.Success -> value
        is CapabilityResult.Unsupported -> throw AssertionError("expected the verb served, got Unsupported($capability): $reason")
    }
