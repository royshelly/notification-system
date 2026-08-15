package com.acme.webhooknotificationprocessor.service

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException

class ApiKeyAuthenticatorTest {

    private val validKey = "super-secret-key"

    private fun newAuthenticator(configured: String = validKey) =
        ApiKeyAuthenticator(configured)

    @Test
    fun `authenticate returns true when api key matches configured`() {
        val authenticator = newAuthenticator()
        assertTrue(authenticator.authenticate(validKey))
    }

    @Test
    fun `authenticate returns false when api key does not match`() {
        val authenticator = newAuthenticator()
        assertFalse(authenticator.authenticate("wrong-key"))
    }

    @Test
    fun `authenticate returns false when api key is null`() {
        val authenticator = newAuthenticator()
        assertFalse(authenticator.authenticate(null))
    }

    @Test
    fun `authenticate returns false when api key is empty`() {
        val authenticator = newAuthenticator()
        assertFalse(authenticator.authenticate(""))
    }

    @Test
    fun `authenticate returns false when configured key is blank`() {
        val authenticator = newAuthenticator(configured = "")
        assertFalse(authenticator.authenticate(validKey))
    }

    @Test
    fun `authenticate returns false when configured key is whitespace only`() {
        val authenticator = newAuthenticator(configured = "   ")
        assertFalse(authenticator.authenticate(validKey))
    }

    @Test
    fun `requireValidApiKey passes silently for valid key`() {
        val authenticator = newAuthenticator()
        authenticator.requireValidApiKey(validKey)
    }

    @Test
    fun `requireValidApiKey throws 401 for invalid key`() {
        val authenticator = newAuthenticator()
        val ex = assertThrows(ResponseStatusException::class.java) {
            authenticator.requireValidApiKey("bad-key")
        }
        assertEquals(HttpStatus.UNAUTHORIZED, ex.statusCode)
    }

    @Test
    fun `requireValidApiKey throws 401 for null key`() {
        val authenticator = newAuthenticator()
        val ex = assertThrows(ResponseStatusException::class.java) {
            authenticator.requireValidApiKey(null)
        }
        assertEquals(HttpStatus.UNAUTHORIZED, ex.statusCode)
    }

    @Test
    fun `requireValidApiKey throws 401 for empty key`() {
        val authenticator = newAuthenticator()
        val ex = assertThrows(ResponseStatusException::class.java) {
            authenticator.requireValidApiKey("")
        }
        assertEquals(HttpStatus.UNAUTHORIZED, ex.statusCode)
    }

    @Test
    fun `requireValidApiKey throws 401 when configured key is blank`() {
        val authenticator = newAuthenticator(configured = "")
        val ex = assertThrows(ResponseStatusException::class.java) {
            authenticator.requireValidApiKey(validKey)
        }
        assertEquals(HttpStatus.UNAUTHORIZED, ex.statusCode)
    }

    @Test
    fun `authenticate returns false for key that is prefix of configured`() {
        val authenticator = newAuthenticator()
        assertFalse(authenticator.authenticate("super-secret"))
    }

    @Test
    fun `authenticate returns false for key longer than configured`() {
        val authenticator = newAuthenticator()
        assertFalse(authenticator.authenticate(validKey + "extra"))
    }
}
