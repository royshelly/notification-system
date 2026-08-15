package com.acme.webhooknotificationprocessor.service

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
 * Security filter/service responsible for authenticating inbound webhook requests
 * via the X-Api-Key header.
 *
 * Business rules enforced:
 *  - invalid_api_key -> reject with HTTP 401 before any processing (no persistence, no retry, no DLQ).
 *
 * The comparison is performed in constant time to mitigate timing attacks.
 * TLS 1.3+ enforcement is a transport/edge concern handled by configuration, not this class.
 */
@Service
class ApiKeyAuthenticator(
    @Value("\${webhook.api-key:\${WEBHOOK_API_KEY:}}")
    private val configuredApiKey: String
) {

    private val log = LoggerFactory.getLogger(ApiKeyAuthenticator::class.java)

    /**
     * Validates the supplied API key against the configured WEBHOOK_API_KEY using a
     * constant-time comparison.
     *
     * @return true if the key is present and matches; false otherwise.
     */
    fun authenticate(apiKey: String?): Boolean {
        if (configuredApiKey.isBlank()) {
            log.error("WEBHOOK_API_KEY is not configured; rejecting all authentication attempts")
            return false
        }
        if (apiKey.isNullOrEmpty()) {
            log.warn("Authentication failed: missing X-Api-Key header")
            return false
        }
        val matches = constantTimeEquals(apiKey, configuredApiKey)
        if (!matches) {
            log.warn("Authentication failed: invalid X-Api-Key")
        }
        return matches
    }

    /**
     * Enforces a valid API key, throwing an HTTP 401 error when missing or invalid.
     * This is intended to be called at the authentication filter/controller boundary
     * before any request processing occurs.
     */
    fun requireValidApiKey(apiKey: String?) {
        if (!authenticate(apiKey)) {
            throw ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid or missing API key")
        }
    }

    /**
     * Constant-time comparison of two strings to prevent timing side-channel attacks.
     */
    private fun constantTimeEquals(a: String, b: String): Boolean {
        val aBytes = a.toByteArray(StandardCharsets.UTF_8)
        val bBytes = b.toByteArray(StandardCharsets.UTF_8)
        return MessageDigest.isEqual(aBytes, bBytes)
    }
}
