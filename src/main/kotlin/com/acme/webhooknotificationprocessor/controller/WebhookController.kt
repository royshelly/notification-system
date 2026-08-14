package com.acme.webhooknotificationprocessor.controller

import com.acme.webhooknotificationprocessor.service.SignatureValidator
import com.acme.webhooknotificationprocessor.service.IdempotencyService
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.time.Instant
import java.util.UUID

/**
 * HTTP ingestion endpoint for incoming Stripe payment notifications.
 *
 * Contract:
 *  - 400 -> missing payment_id / malformed payload (no enqueue)
 *  - 200 -> duplicate (cached idempotent response returned)
 *  - 202 -> accepted, persisted and enqueued for async processing
 *  - 401 -> invalid signature
 *  - 5xx -> ingestion infra failure so Stripe retries (outer safety net)
 */
@RestController
@RequestMapping("/webhooks")
class WebhookController(
    private val signatureValidator: SignatureValidator,
    private val idempotencyService: IdempotencyService,
    private val notificationRepository: NotificationRepository,
    private val ingestionQueue: IngestionQueue
) {

    private val log = LoggerFactory.getLogger(WebhookController::class.java)

    companion object {
        private const val SIGNATURE_HEADER = "Stripe-Signature"
        private const val PAYMENT_ID_FIELD = "payment_id"
        private const val NOTIFICATION_ID_FIELD = "id"
        private const val EVENT_TYPE_FIELD = "type"
    }

    @PostMapping(
        "/stripe",
        consumes = [MediaType.APPLICATION_JSON_VALUE],
        produces = [MediaType.APPLICATION_JSON_VALUE]
    )
    fun receiveStripeWebhook(
        @RequestHeader(value = SIGNATURE_HEADER, required = false) signatureHeader: String?,
        @RequestBody rawPayload: String
    ): ResponseEntity<Map<String, Any?>> {
        val startNanos = System.nanoTime()

        // 1. Validate signature header presence
        if (signatureHeader.isNullOrBlank()) {
            log.warn("Rejected webhook: missing {} header", SIGNATURE_HEADER)
            return ResponseEntity
                .status(HttpStatus.UNAUTHORIZED)
                .body(errorBody("missing_signature", "Stripe-Signature header is required"))
        }

        // 2. Validate HMAC signature (TLS 1.3, HMAC)
        val signatureValid = try {
            signatureValidator.isValid(rawPayload, signatureHeader)
        } catch (ex: Exception) {
            log.error("Signature validation failed unexpectedly", ex)
            return ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(errorBody("signature_validation_error", "Unable to validate signature"))
        }

        if (!signatureValid) {
            log.warn("Rejected webhook: invalid signature")
            return ResponseEntity
                .status(HttpStatus.UNAUTHORIZED)
                .body(errorBody("invalid_signature", "Signature verification failed"))
        }

        // 3. Extract critical fields
        val paymentId = extractField(rawPayload, PAYMENT_ID_FIELD)
        val notificationId = extractField(rawPayload, NOTIFICATION_ID_FIELD)
        val eventType = extractField(rawPayload, EVENT_TYPE_FIELD)

        // 4. Return early with 400 if payment_id missing
        if (paymentId.isNullOrBlank()) {
            log.warn("Rejected webhook: {} missing in payload", PAYMENT_ID_FIELD)
            return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(errorBody("missing_payment_id", "payment_id is required"))
        }

        // Composite idempotency key: (notification_id, event_type)
        val resolvedNotificationId = notificationId?.takeIf { it.isNotBlank() }
            ?: UUID.randomUUID().toString()
        val resolvedEventType = eventType?.takeIf { it.isNotBlank() } ?: "unknown"
        val idempotencyKey = "$resolvedNotificationId:$resolvedEventType"

        // 5. Check idempotency cache; return cached 200 on duplicate
        try {
            val cached = idempotencyService.findCachedResponse(idempotencyKey)
            if (cached != null) {
                log.info("Duplicate notification detected for key={}, returning cached response", idempotencyKey)
                return ResponseEntity
                    .status(HttpStatus.OK)
                    .body(cached)
            }
        } catch (ex: Exception) {
            // Idempotency store outage -> treat as infra failure so Stripe retries.
            log.error("Idempotency check failed for key={}", idempotencyKey, ex)
            return ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(errorBody("idempotency_check_error", "Unable to verify idempotency"))
        }

        // 6. Persist raw notification durably and enqueue to processing queue
        try {
            val persistedId = notificationRepository.persistRaw(
                notificationId = resolvedNotificationId,
                eventType = resolvedEventType,
                paymentId = paymentId,
                rawPayload = rawPayload,
                receivedAt = Instant.now()
            )

            ingestionQueue.enqueue(idempotencyKey)

            val acceptedBody: Map<String, Any?> = mapOf(
                "status" to "accepted",
                "notification_id" to resolvedNotificationId,
                "event_type" to resolvedEventType,
                "payment_id" to paymentId,
                "persisted_id" to persistedId
            )

            // Cache the accepted response for future duplicate short-circuit.
            try {
                idempotencyService.cacheResponse(idempotencyKey, acceptedBody)
            } catch (ex: Exception) {
                // Non-fatal: durable dedupe still enforced downstream.
                log.warn("Failed to cache idempotent response for key={}", idempotencyKey, ex)
            }

            val elapsedMs = (System.nanoTime() - startNanos) / 1_000_000.0
            log.info(
                "Accepted webhook key={} paymentId={} in {}ms",
                idempotencyKey, paymentId, elapsedMs
            )

            return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(acceptedBody)
        } catch (ex: Exception) {
            // Durability or enqueue failure -> 5xx so Stripe retries (outer safety net).
            log.error("Failed to persist/enqueue notification key={}", idempotencyKey, ex)
            return ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(errorBody("ingestion_failure", "Unable to accept notification, please retry"))
        }
    }

    private fun extractField(payload: String, field: String): String? {
        // Lightweight extraction to keep the ingestion path fast (<50ms).
        // Full parsing/validation happens asynchronously in the worker.
        val regex = Regex("\"$field\"\\s*:\\s*\"([^\"]*)\"")
        return regex.find(payload)?.groupValues?.getOrNull(1)
    }

    private fun errorBody(code: String, message: String): Map<String, Any?> =
        mapOf(
            "error" to code,
            "message" to message,
            "timestamp" to Instant.now().toString()
        )
}
