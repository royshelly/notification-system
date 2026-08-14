package com.acme.webhooknotificationprocessor.service

import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import java.nio.charset.StandardCharsets
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * Verifies the Stripe-Signature HMAC header for inbound webhook notifications.
 *
 * Responsibilities:
 *  - Verify Stripe-Signature HMAC using the signing secret.
 *  - Enforce timestamp tolerance to prevent replay attacks.
 *  - Reject invalid signatures with HTTP 400.
 */
@Service
class SignatureValidator(
    private val secretsManager: SecretsManager
) {

    private val logger = LoggerFactory.getLogger(SignatureValidator::class.java)

    companion object {
        private const val HMAC_ALGORITHM = "HmacSHA256"
        private const val SIGNING_SECRET_KEY = "stripe.webhook.signing.secret"
        // Tolerance window (in seconds) for accepting a webhook based on its timestamp.
        private const val DEFAULT_TOLERANCE_SECONDS = 300L
        private const val TIMESTAMP_PREFIX = "t"
        private const val SIGNATURE_PREFIX = "v1"
    }

    /**
     * Validate the supplied Stripe-Signature header against the raw request payload.
     *
     * @param payload the raw (unmodified) request body bytes/string.
     * @param signatureHeader the value of the `Stripe-Signature` header.
     * @throws ResponseStatusException with 400 if the signature is missing, malformed,
     *         expired (replay), or does not match.
     */
    fun validate(
        payload: String,
        signatureHeader: String?,
        toleranceSeconds: Long = DEFAULT_TOLERANCE_SECONDS
    ) {
        if (signatureHeader.isNullOrBlank()) {
            logger.warn("Rejecting webhook: missing Stripe-Signature header")
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Missing Stripe-Signature header")
        }

        val parsed = parseSignatureHeader(signatureHeader)

        val timestamp = parsed.timestamp
            ?: run {
                logger.warn("Rejecting webhook: signature header missing timestamp")
                throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Malformed Stripe-Signature header")
            }

        if (parsed.signatures.isEmpty()) {
            logger.warn("Rejecting webhook: signature header missing v1 signatures")
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Malformed Stripe-Signature header")
        }

        enforceTimestampTolerance(timestamp, toleranceSeconds)

        val signingSecret = resolveSigningSecret()
        val signedPayload = "$timestamp.$payload"
        val expectedSignature = computeHmac(signedPayload, signingSecret)

        val matched = parsed.signatures.any { candidate ->
            constantTimeEquals(candidate, expectedSignature)
        }

        if (!matched) {
            logger.warn("Rejecting webhook: no signature matched expected HMAC")
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid signature")
        }

        logger.debug("Webhook signature validated successfully (timestamp={})", timestamp)
    }

    private fun resolveSigningSecret(): String {
        val secret = secretsManager.getSecret(SIGNING_SECRET_KEY)
        if (secret.isBlank()) {
            logger.error("Signing secret not configured under key '{}'", SIGNING_SECRET_KEY)
            // Configuration/infra failure -> surface as 5xx so Stripe retries.
            throw ResponseStatusException(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "Webhook signing secret unavailable"
            )
        }
        return secret
    }

    private fun enforceTimestampTolerance(timestamp: Long, toleranceSeconds: Long) {
        val now = System.currentTimeMillis() / 1000L
        val delta = Math.abs(now - timestamp)
        if (delta > toleranceSeconds) {
            logger.warn(
                "Rejecting webhook: timestamp outside tolerance (delta={}s, tolerance={}s)",
                delta, toleranceSeconds
            )
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Timestamp outside of tolerance window (possible replay)"
            )
        }
    }

    private fun parseSignatureHeader(header: String): ParsedSignature {
        var timestamp: Long? = null
        val signatures = mutableListOf<String>()

        header.split(",").forEach { part ->
            val kv = part.trim().split("=", limit = 2)
            if (kv.size == 2) {
                val key = kv[0].trim()
                val value = kv[1].trim()
                when (key) {
                    TIMESTAMP_PREFIX -> timestamp = value.toLongOrNull()
                    SIGNATURE_PREFIX -> if (value.isNotEmpty()) signatures.add(value)
                }
            }
        }

        return ParsedSignature(timestamp, signatures)
    }

    private fun computeHmac(data: String, secret: String): String {
        return try {
            val mac = Mac.getInstance(HMAC_ALGORITHM)
            val keySpec = SecretKeySpec(secret.toByteArray(StandardCharsets.UTF_8), HMAC_ALGORITHM)
            mac.init(keySpec)
            val raw = mac.doFinal(data.toByteArray(StandardCharsets.UTF_8))
            toHex(raw)
        } catch (ex: Exception) {
            logger.error("Failed to compute HMAC signature", ex)
            throw ResponseStatusException(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "Unable to compute signature"
            )
        }
    }

    private fun toHex(bytes: ByteArray): String {
        val sb = StringBuilder(bytes.size * 2)
        for (b in bytes) {
            val i = b.toInt() and 0xFF
            sb.append(Character.forDigit(i shr 4, 16))
            sb.append(Character.forDigit(i and 0x0F, 16))
        }
        return sb.toString()
    }

    /**
     * Constant-time comparison to avoid timing attacks.
     */
    private fun constantTimeEquals(a: String, b: String): Boolean {
        val aBytes = a.toByteArray(StandardCharsets.UTF_8)
        val bBytes = b.toByteArray(StandardCharsets.UTF_8)
        if (aBytes.size != bBytes.size) {
            return false
        }
        var result = 0
        for (i in aBytes.indices) {
            result = result or (aBytes[i].toInt() xor bBytes[i].toInt())
        }
        return result == 0
    }

    private data class ParsedSignature(
        val timestamp: Long?,
        val signatures: List<String>
    )
}

/**
 * Abstraction over the secrets store used to resolve the Stripe webhook signing secret.
 * Implemented elsewhere (e.g. backed by AWS Secrets Manager / Vault).
 */
interface SecretsManager {
    fun getSecret(key: String): String
}
