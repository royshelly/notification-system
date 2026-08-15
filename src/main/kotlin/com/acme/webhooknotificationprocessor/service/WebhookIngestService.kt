package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.IngestResult
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationResponse
import com.acme.webhooknotificationprocessor.dto.RetryMessage
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

@Service
class WebhookIngestService(
    private val notificationValidator: NotificationValidator,
    private val notificationRepository: NotificationRepository,
    private val retryQueuePublisher: RetryQueuePublisher,
    private val deactivationService: DeactivationService
) {

    private val log = LoggerFactory.getLogger(WebhookIngestService::class.java)

    companion object {
        private const val MAX_RETRIES = 3
    }

    @Transactional
    fun ingest(request: PaymentNotificationRequest): IngestResult {
        // Rule: notification_without_payment_id -> 400 (validator throws)
        notificationValidator.validate(request)

        val paymentId = request.paymentId!!
        val eventType = request.eventType ?: "UNKNOWN"
        val accountNum = request.accountNum!!
        val retryCount = request.retryCount

        // Idempotency fast-path: return prior status if a notification already exists.
        val existing = notificationRepository.findByPaymentId(paymentId)
        if (existing.isPresent) {
            val prior = existing.get()
            log.info(
                "Idempotent replay for paymentId={} existing status={}",
                paymentId, prior.status
            )
            return idempotentResult(prior)
        }

        // Persist as RECEIVED. Rely on unique constraint for concurrent duplicates.
        val notification = Notification().apply {
            this.paymentId = paymentId
            this.eventType = eventType
            this.accountNum = accountNum
            this.status = NotificationStatus.RECEIVED
            this.retryCount = retryCount
            this.createdAt = Instant.now()
            this.updatedAt = Instant.now()
        }

        val saved: Notification = try {
            notificationRepository.saveAndFlush(notification)
        } catch (ex: DataIntegrityViolationException) {
            // Duplicate payment_id concurrent insert -> idempotent replay.
            log.warn(
                "Unique violation on paymentId={}, treating as idempotent replay: {}",
                paymentId, ex.message
            )
            val prior = notificationRepository.findByPaymentId(paymentId)
            if (prior.isPresent) {
                return idempotentResult(prior.get())
            }
            // If we cannot re-read, surface as idempotent-accepted to avoid data loss.
            return IngestResult(
                response = PaymentNotificationResponse(
                    notificationId = null,
                    paymentId = paymentId,
                    status = NotificationStatus.RECEIVED,
                    retryCount = retryCount,
                    message = "Duplicate notification accepted (idempotent replay)"
                ),
                httpStatus = 202
            )
        }

        return if (retryCount >= MAX_RETRIES) {
            handleRetryExhausted(saved)
        } else {
            handleRetryScheduling(saved)
        }
    }

    private fun handleRetryScheduling(notification: Notification): IngestResult {
        val attempt = notification.retryCount + 1
        val backoff = retryQueuePublisher.computeBackoffSeconds(attempt)

        notification.status = NotificationStatus.QUEUED_FOR_RETRY
        notification.updatedAt = Instant.now()
        val updated = notificationRepository.save(notification)

        val retryMessage = RetryMessage(
            notificationId = updated.id,
            paymentId = updated.paymentId,
            accountNum = updated.accountNum,
            attempt = attempt,
            backoffSeconds = backoff
        )
        retryQueuePublisher.publish(retryMessage)

        log.info(
            "Queued notification id={} paymentId={} for retry attempt={} backoff={}s",
            updated.id, updated.paymentId, attempt, backoff
        )

        return IngestResult(
            response = PaymentNotificationResponse(
                notificationId = updated.id,
                paymentId = updated.paymentId,
                status = updated.status,
                retryCount = updated.retryCount,
                message = "Notification queued for retry with backoff ${backoff}s"
            ),
            httpStatus = 202
        )
    }

    private fun handleRetryExhausted(notification: Notification): IngestResult {
        log.warn(
            "Retry count {} exceeds max {} for paymentId={}; deactivating account",
            notification.retryCount, MAX_RETRIES, notification.paymentId
        )

        val failed = deactivationService.deactivateAndFail(notification)

        return IngestResult(
            response = PaymentNotificationResponse(
                notificationId = failed.id,
                paymentId = failed.paymentId,
                status = failed.status,
                retryCount = failed.retryCount,
                message = "Retry limit exceeded; account deactivated and notification failed"
            ),
            httpStatus = 409
        )
    }

    private fun idempotentResult(prior: Notification): IngestResult {
        val httpStatus = when (prior.status) {
            NotificationStatus.FAILED, NotificationStatus.DEACTIVATED -> 409
            else -> 202
        }
        return IngestResult(
            response = PaymentNotificationResponse(
                notificationId = prior.id,
                paymentId = prior.paymentId,
                status = prior.status,
                retryCount = prior.retryCount,
                message = "Idempotent replay; returning prior notification status"
            ),
            httpStatus = httpStatus
        )
    }
}
