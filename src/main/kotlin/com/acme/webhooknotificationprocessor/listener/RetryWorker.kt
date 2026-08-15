package com.acme.webhooknotificationprocessor.listener

import com.acme.webhooknotificationprocessor.config.DownstreamPublisher
import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.DownstreamResultMessage
import com.acme.webhooknotificationprocessor.dto.RetryMessage
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import com.acme.webhooknotificationprocessor.service.DeactivationService
import io.awspring.cloud.sqs.annotation.SqsListener
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Component
class RetryWorker(
    private val notificationRepository: NotificationRepository,
    private val deactivationService: DeactivationService,
    private val downstreamPublisher: DownstreamPublisher,
    private val retryQueuePublisher: RetryQueuePublisher
) {

    private val log = LoggerFactory.getLogger(RetryWorker::class.java)

    companion object {
        private const val MAX_RETRIES = 3
        private val TERMINAL_STATES = setOf(
            NotificationStatus.SUCCEEDED,
            NotificationStatus.FAILED,
            NotificationStatus.DEACTIVATED
        )
    }

    @SqsListener("\${app.sqs.retry-queue:retry-queue}")
    @Transactional
    fun onMessage(message: RetryMessage) {
        log.info(
            "Received retry message notificationId={} paymentId={} attempt={}",
            message.notificationId, message.paymentId, message.attempt
        )

        val notification = loadNotification(message.notificationId)
        if (notification == null) {
            log.warn(
                "Notification {} not found for retry message; routing to DLQ",
                message.notificationId
            )
            retryQueuePublisher.sendToDlq(message, "notification_not_found")
            return
        }

        if (TERMINAL_STATES.contains(notification.status)) {
            log.info(
                "Notification {} already in terminal state {}; skipping (idempotent no-op)",
                notification.id, notification.status
            )
            return
        }

        if (notification.status != NotificationStatus.RECEIVED &&
            notification.status != NotificationStatus.QUEUED_FOR_RETRY
        ) {
            log.warn(
                "Notification {} in unexpected status {}; skipping",
                notification.id, notification.status
            )
            return
        }

        transitionToProcessing(notification)

        try {
            processBusinessLogic(notification, message)
        } catch (ex: Exception) {
            log.error(
                "Transient failure processing notification {}: {}",
                notification.id, ex.message, ex
            )
            handleTransientFailure(notification, message, ex)
        }
    }

    private fun loadNotification(id: UUID): Notification? {
        return notificationRepository.findById(id).orElse(null)
    }

    private fun transitionToProcessing(notification: Notification) {
        notification.status = NotificationStatus.PROCESSING
        notification.updatedAt = Instant.now()
        notificationRepository.save(notification)
        log.debug("Notification {} transitioned to PROCESSING", notification.id)
    }

    private fun processBusinessLogic(notification: Notification, message: RetryMessage) {
        if (notification.retryCount >= MAX_RETRIES) {
            log.info(
                "Notification {} exceeded max retries ({}); deactivating account",
                notification.id, notification.retryCount
            )
            handleMaxRetriesExceeded(notification)
            return
        }

        publishDownstreamSuccess(notification)

        notification.status = NotificationStatus.SUCCEEDED
        notification.updatedAt = Instant.now()
        notificationRepository.save(notification)
        log.info("Notification {} processed successfully -> SUCCEEDED", notification.id)
    }

    private fun handleMaxRetriesExceeded(notification: Notification) {
        val deactivated = deactivationService.deactivateAndFail(notification)
        publishResultQuietly(
            DownstreamResultMessage(
                notificationId = deactivated.id,
                paymentId = deactivated.paymentId,
                accountNum = deactivated.accountNum,
                status = deactivated.status
            )
        )
        log.info(
            "Notification {} marked {} after max retries",
            deactivated.id, deactivated.status
        )
    }

    private fun publishResultQuietly(message: DownstreamResultMessage) {
        try {
            downstreamPublisher.publishResult(message)
        } catch (ex: Exception) {
            log.warn(
                "Failed to publish downstream result for notification {} in terminal flow: {}",
                message.notificationId, ex.message
            )
        }
    }

    private fun publishDownstreamSuccess(notification: Notification) {
        downstreamPublisher.publishResult(
            DownstreamResultMessage(
                notificationId = notification.id,
                paymentId = notification.paymentId,
                accountNum = notification.accountNum,
                status = NotificationStatus.SUCCEEDED
            )
        )
    }

    private fun handleTransientFailure(
        notification: Notification,
        message: RetryMessage,
        cause: Exception
    ) {
        val nextAttempt = notification.retryCount + 1
        notification.retryCount = nextAttempt
        notification.updatedAt = Instant.now()

        if (nextAttempt >= MAX_RETRIES) {
            log.warn(
                "Notification {} exhausted retries after transient failure; deactivating and failing",
                notification.id
            )
            notificationRepository.save(notification)
            handleMaxRetriesExceeded(notification)

            retryQueuePublisher.sendToDlq(
                message,
                "retries_exhausted: ${cause.message}"
            )
            return
        }

        val backoffSeconds = retryQueuePublisher.computeBackoffSeconds(nextAttempt)
        notification.status = NotificationStatus.QUEUED_FOR_RETRY
        notificationRepository.save(notification)

        retryQueuePublisher.publish(
            RetryMessage(
                notificationId = notification.id,
                paymentId = notification.paymentId,
                accountNum = notification.accountNum,
                attempt = nextAttempt,
                backoffSeconds = backoffSeconds
            )
        )
        log.info(
            "Notification {} re-enqueued for retry attempt={} backoffSeconds={}",
            notification.id, nextAttempt, backoffSeconds
        )
    }
}
