package org.krost.unidrive

import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1161: what a log line says of an exception in place of its message. */
class NameAndStatusTest {
    @Test
    fun `a provider exception with a status names both`() {
        assertEquals("ProviderException 503", ProviderException("cannot read plan.txt", httpStatus = 503).nameAndStatus())
    }

    @Test
    fun `a provider exception without a status names its class alone`() {
        assertEquals("ProviderException", ProviderException("cannot read plan.txt").nameAndStatus())
    }

    @Test
    fun `another exception names its class alone`() {
        assertEquals("IOException", IOException("HTTP 503 on plan.txt").nameAndStatus())
    }
}
