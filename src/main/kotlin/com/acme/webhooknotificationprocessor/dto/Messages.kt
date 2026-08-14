package com.acme.webhooknotificationprocessor.dto

import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotNull
import jakarta.validation.constraints.Positive
import java.math.BigDecimal
import java.time.Instant

/**
 * Incoming webhook payload from Stripe (payment notification).
 */
data class WebhookNotificationRequest(

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    @field:NotBlank(message = "paymentId is required")
    val paymentId: String,

    @field:NotBlank(message = "eventType is required")
    val eventType: String,

    @field:NotBlank(message = "accountId is required")
    val accountId: String,

    val amount: BigDecimal? = null,

    val currency: String? = null,

    val status: String? = null,

    val createdAt: Instant? = null,

    val metadata: Map<String, String> = emptyMap()
)

/**
 * Synchronous response returned by the WebhookController on ingestion.
 */
data class WebhookNotificationResponse(
    val notificationId: String,
    val paymentId: String,
    val status: ProcessingStatus,
    val accepted: Boolean,
    val message: String? = null,
    val receivedAt: Instant = Instant.now()
)

/**
 * Standard error body for 4xx/5xx responses.
 */
data class ErrorResponse(
    val timestamp: Instant = Instant.now(),
    val status: Int,
    val error: String,
    val code: String? = null,
    val message: String,
    val path: String? = null,
    val fieldErrors: List<FieldValidationError> = emptyList()
)

data class FieldValidationError(
    val field: String,
    val message: String,
    val rejectedValue: Any? = null
)

/**
 * Processing lifecycle status.
 */
enum class ProcessingStatus {
    RECEIVED,
    ACCEPTED,
    PROCESSING,
    DUPLICATE,
    RETRYING,
    COMPLETED,
    FAILED,
    DEAD_LETTERED
}

/**
 * Signature validation input/output for the SignatureValidator.
 */
data class SignatureValidationRequest(

    @field:NotBlank(message = "signature header is required")
    val signatureHeader: String,

    @field:NotNull(message = "payload bytes are required")
    val payload: ByteArray,

    val timestamp: Long? = null
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as SignatureValidationRequest
        if (signatureHeader != other.signatureHeader) return false
        if (!payload.contentEquals(other.payload)) return false
        if (timestamp != other.timestamp) return false
        return true
    }

    override fun hashCode(): Int {
        var result = signatureHeader.hashCode()
        result = 31 * result + payload.contentHashCode()
        result = 31 * result + (timestamp?.hashCode() ?: 0)
        return result
    }
}

data class SignatureValidationResult(
    val valid: Boolean,
    val reason: String? = null
)

/**
 * Composite idempotency key (notification_id, event_type).
 */
data class IdempotencyKey(

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    @field:NotBlank(message = "eventType is required")
    val eventType: String
)

/**
 * Cached idempotent record stored in Redis / PostgreSQL.
 */
data class IdempotencyRecord(
    @field:Valid
    val key: IdempotencyKey,
    val status: ProcessingStatus,
    val cachedResponse: WebhookNotificationResponse? = null,
    val httpStatus: Int,
    val createdAt: Instant = Instant.now(),
    val ttlSeconds: Long = 86_400
)

/**
 * Internal message enqueued to the IngestionQueue / RetryQueue and consumed
 * by NotificationWorker.
 */
data class NotificationMessage(

    @field:NotBlank(message = "messageId is required")
    val messageId: String,

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    @field:NotBlank(message = "paymentId is required")
    val paymentId: String,

    @field:NotBlank(message = "eventType is required")
    val eventType: String,

    @field:NotBlank(message = "accountId is required")
    val accountId: String,

    val amount: BigDecimal? = null,

    val currency: String? = null,

    val payload: Map<String, String> = emptyMap(),

    @field:Min(value = 0, message = "retryCount cannot be negative")
    val retryCount: Int = 0,

    @field:Min(value = 0, message = "maxRetries cannot be negative")
    val maxRetries: Int = 3,

    val enqueuedAt: Instant = Instant.now(),

    val nextVisibleAt: Instant? = null
)

/**
 * Envelope for messages placed on the RetryQueue with backoff scheduling.
 */
data class RetryMessage(
    @field:Valid
    val message: NotificationMessage,

    @field:Positive(message = "backoffMillis must be positive")
    val backoffMillis: Long,

    val attempt: Int,

    val scheduledAt: Instant = Instant.now()
)

/**
 * Envelope for messages routed to the DeadLetterQueue.
 */
data class DeadLetterMessage(
    @field:Valid
    val message: NotificationMessage,

    @field:NotBlank(message = "reason is required")
    val reason: String,

    val failureCode: String? = null,

    val lastError: String? = null,

    val deadLetteredAt: Instant = Instant.now(),

    val retentionUntil: Instant = Instant.now().plusSeconds(14L * 24 * 60 * 60)
)

/**
 * Domain event published on the EventBus.
 */
data class NotificationEvent(

    @field:NotBlank(message = "eventId is required")
    val eventId: String,

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    @field:NotBlank(message = "paymentId is required")
    val paymentId: String,

    @field:NotNull(message = "type is required")
    val type: NotificationEventType,

    val accountId: String? = null,

    val occurredAt: Instant = Instant.now(),

    val attributes: Map<String, String> = emptyMap()
)

enum class NotificationEventType {
    NOTIFICATION_RECEIVED,
    NOTIFICATION_PROCESSED,
    NOTIFICATION_RETRIED,
    NOTIFICATION_FAILED,
    ACCOUNT_DEACTIVATED,
    SMS_SENT,
    DEAD_LETTERED
}

/**
 * Request to deactivate an account (terminal failure flow).
 */
data class AccountDeactivationRequest(

    @field:NotBlank(message = "accountId is required")
    val accountId: String,

    @field:NotBlank(message = "reason is required")
    val reason: String,

    val relatedPaymentId: String? = null
)

data class AccountDeactivationResult(
    val accountId: String,
    val deactivated: Boolean,
    val previousStatus: String? = null,
    val deactivatedAt: Instant = Instant.now()
)

/**
 * Request payload for the SmsService (Twilio).
 */
data class SmsRequest(

    @field:NotBlank(message = "toPhoneNumber is required")
    val toPhoneNumber: String,

    @field:NotBlank(message = "body is required")
    val body: String,

    val accountId: String? = null,

    val relatedNotificationId: String? = null
)

data class SmsResult(
    val messageSid: String? = null,
    val delivered: Boolean,
    val status: String? = null,
    val error: String? = null,
    val sentAt: Instant = Instant.now()
)

/**
 * Audit record written by the AuditService and persisted via NotificationRepository.
 */
data class AuditEntry(

    @field:NotBlank(message = "auditId is required")
    val auditId: String,

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    val paymentId: String? = null,

    val accountId: String? = null,

    @field:NotBlank(message = "action is required")
    val action: String,

    @field:NotNull(message = "outcome is required")
    val outcome: ProcessingStatus,

    val detail: String? = null,

    val recordedAt: Instant = Instant.now()
)

/**
 * Durable persistence model for a processed notification.
 */
data class NotificationRecord(

    @field:NotBlank(message = "notificationId is required")
    val notificationId: String,

    @field:NotBlank(message = "paymentId is required")
    val paymentId: String,

    @field:NotBlank(message = "eventType is required")
    val eventType: String,

    @field:NotBlank(message = "accountId is required")
    val accountId: String,

    @field:NotNull(message = "status is required")
    val status: ProcessingStatus,

    @field:Min(value = 0, message = "retryCount cannot be negative")
    val retryCount: Int = 0,

    val amount: BigDecimal? = null,

    val currency: String? = null,

    val lastError: String? = null,

    val createdAt: Instant = Instant.now(),

    val updatedAt: Instant = Instant.now()
)
