package com.acme.webhooknotificationprocessor.listener

import com.acme.webhooknotificationprocessor.config.DeadLetterQueue
import com.acme.webhooknotificationprocessor.config.EventBus
import com.acme.webhooknotificationprocessor.config.RetryQueue
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import com.acme.webhooknotificationprocessor.service.AccountService
import com.acme.webhooknotificationprocessor.service.AuditService
import com.acme.webhooknotificationprocessor.service.IdempotencyService
import com.acme.webhooknotificationprocessor.service.SmsService
import io.awspring.cloud.sqs.annotation.SqsListener
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component

/**
 * Async consumer for payment notifications.
 *
 * Consumes messages from the ingestion SQS queue, re-checks idempotency (defence in depth
 * against at-least-once delivery), evaluates business rules based on retry_count, and
 * orchestrates the terminal flow (deactivate + SMS + audit) or exponential backoff requeue.
 */
@Component
class NotificationWorker(
    private val idempotencyService: IdempotencyService,
    private val accountService: AccountService,
    private val smsService: SmsService,
    private val auditService: AuditService,
    private val notificationRepository: NotificationRepository,
    private val retryQueue: RetryQueue,
    private val eventBus: EventBus,
    private val deadLetterQueue: DeadLetterQueue
) {

    private val log = LoggerFactory.getLogger(NotificationWorker::class.java)

    companion object {
        private const val MAX_RETRIES = 3
        private val BACKOFF_MILLIS = longArrayOf(1_000L, 2_000L, 4_000L, 8_000L)
    }

    /**
     * Entry point for SQS-delivered notification messages.
     *
     * Transient failures are propagated (throw) so the message returns to the queue via
     * visibility-timeout expiry and is retried up to maxReceiveCount, then routed to the DLQ.
     */
    @SqsListener("\${app.queues.ingestion:ingestion-queue}")
    fun onMessage(message: NotificationMessage) {
        val compositeKey = buildKey(message)
        log.info("Received notification key={} retryCount={}", compositeKey, message.retryCount)

        if (message.paymentId.isNullOrBlank()) {
            // Defensive: controller should have rejected this synchronously (400).
            log.warn("Discarding notification without paymentId key={}", compositeKey)
            return
        }

        try {
            processMessage(message, compositeKey)
        } catch (ex: TransientProcessingException) {
            // Let the broker redeliver via visibility timeout / maxReceiveCount -> DLQ.
            log.warn("Transient failure processing key={}, will be redelivered: {}", compositeKey, ex.message)
            throw ex
        } catch (ex: Exception) {
            log.error("Unexpected failure processing key={}", compositeKey, ex)
            throw ex
        }
    }

    private fun processMessage(message: NotificationMessage, compositeKey: String) {
        // Re-check idempotency before doing any work (exactly-once semantics over at-least-once delivery).
        if (idempotencyService.isProcessed(compositeKey)) {
            log.info("Duplicate notification detected, skipping reprocessing key={}", compositeKey)
            eventBus.publish(NotificationResultEvent(compositeKey, ResultStatus.DUPLICATE, message.notificationId))
            return
        }

        if (message.retryCount >= MAX_RETRIES) {
            handleTerminal(message, compositeKey)
        } else {
            handleRetry(message, compositeKey)
        }
    }

    /**
     * Terminal flow (retry_count >= 3): deactivate the account, notify via SMS, audit,
     * mark FAILED and route the original message to the DLQ for visibility.
     */
    private fun handleTerminal(message: NotificationMessage, compositeKey: String) {
        log.warn("retry_count>=3 reached, executing terminal flow key={}", compositeKey)
        try {
            accountService.deactivate(message.accountId)
            smsService.sendFailureNotice(message.accountId, message.paymentId)
            auditService.recordFailure(message.notificationId, message.paymentId, message.eventType)
            notificationRepository.markFailed(message.notificationId, message.eventType)

            idempotencyService.markProcessed(compositeKey)
            deadLetterQueue.route(message)

            eventBus.publish(
                NotificationResultEvent(compositeKey, ResultStatus.FAILED_TERMINAL, message.notificationId)
            )
            log.info("Terminal flow completed key={}", compositeKey)
        } catch (ex: Exception) {
            // External-service/DB failure during terminal flow -> treat as transient so it retries;
            // circuit breaker + backoff apply at the service level.
            throw TransientProcessingException("Terminal flow failed for key=$compositeKey", ex)
        }
    }

    /**
     * retry_count < 3: requeue with exponential backoff and increment retry_count.
     */
    private fun handleRetry(message: NotificationMessage, compositeKey: String) {
        val delayMillis = backoffFor(message.retryCount)
        val nextMessage = message.copy(retryCount = message.retryCount + 1)

        log.info(
            "Enqueuing retry key={} nextRetryCount={} delayMs={}",
            compositeKey, nextMessage.retryCount, delayMillis
        )

        try {
            retryQueue.enqueue(nextMessage, delayMillis)
            eventBus.publish(
                NotificationResultEvent(compositeKey, ResultStatus.RETRY_SCHEDULED, message.notificationId)
            )
        } catch (ex: Exception) {
            throw TransientProcessingException("Failed to enqueue retry for key=$compositeKey", ex)
        }
    }

    private fun backoffFor(retryCount: Int): Long {
        val idx = retryCount.coerceIn(0, BACKOFF_MILLIS.size - 1)
        return BACKOFF_MILLIS[idx]
    }

    private fun buildKey(message: NotificationMessage): String =
        "${message.notificationId}:${message.eventType}"
}

/**
 * Inbound message payload consumed from the ingestion queue.
 */
data class NotificationMessage(
    val notificationId: String,
    val eventType: String,
    val paymentId: String?,
    val accountId: String,
    val retryCount: Int = 0,
    val payload: String? = null
)

/**
 * Result event published to the EventBus after processing.
 */
data class NotificationResultEvent(
    val compositeKey: String,
    val status: ResultStatus,
    val notificationId: String
)

enum class ResultStatus {
    DUPLICATE,
    RETRY_SCHEDULED,
    FAILED_TERMINAL,
    PROCESSED
}

/**
 * Marker exception for transient failures that should trigger redelivery / backoff.
 */
class TransientProcessingException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause)
