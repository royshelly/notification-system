package com.acme.webhooknotificationprocessor.statemachine

import com.acme.webhooknotificationprocessor.config.DownstreamPublisher
import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.AuditLog
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.DownstreamResultMessage
import com.acme.webhooknotificationprocessor.dto.RetryMessage
import com.acme.webhooknotificationprocessor.repository.AuditLogRepository
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import com.acme.webhooknotificationprocessor.service.DeactivationService
import java.time.Instant
import java.util.UUID

/**
 * Sealed result type for state-machine transitions.
 */
sealed class TransitionResult {

    data class Success(
        val notification: Notification,
        val fromState: NotificationStatus,
        val toState: NotificationStatus,
        val httpStatus: Int,
        val message: String
    ) : TransitionResult()

    data class NoOp(
        val notification: Notification,
        val currentState: NotificationStatus,
        val httpStatus: Int,
        val message: String
    ) : TransitionResult()

    data class Rejected(
        val fromState: NotificationStatus?,
        val attemptedState: NotificationStatus,
        val httpStatus: Int,
        val reason: String
    ) : TransitionResult()

    data class Failure(
        val notification: Notification?,
        val httpStatus: Int,
        val reason: String,
        val cause: Throwable? = null
    ) : TransitionResult()
}

/**
 * Retry-based state machine for webhook payment notifications.
 *
 * States: RECEIVED, PROCESSING, QUEUED_FOR_RETRY, SUCCEEDED, FAILED, DEACTIVATED
 */
class WebhookNotificationProcessorStateMachine(
    private val notificationRepository: NotificationRepository,
    private val auditLogRepository: AuditLogRepository,
    private val retryQueuePublisher: RetryQueuePublisher,
    private val downstreamPublisher: DownstreamPublisher,
    private val deactivationService: DeactivationService
) {

    companion object {
        const val MAX_RETRIES: Int = 3

        private val TERMINAL_STATES: Set<NotificationStatus> = setOf(
            NotificationStatus.SUCCEEDED,
            NotificationStatus.FAILED,
            NotificationStatus.DEACTIVATED
        )

        private val ALLOWED_TRANSITIONS: Map<NotificationStatus, Set<NotificationStatus>> = mapOf(
            NotificationStatus.RECEIVED to setOf(
                NotificationStatus.QUEUED_FOR_RETRY,
                NotificationStatus.DEACTIVATED
            ),
            NotificationStatus.QUEUED_FOR_RETRY to setOf(
                NotificationStatus.PROCESSING
            ),
            NotificationStatus.PROCESSING to setOf(
                NotificationStatus.SUCCEEDED,
                NotificationStatus.QUEUED_FOR_RETRY,
                NotificationStatus.DEACTIVATED,
                NotificationStatus.FAILED
            ),
            NotificationStatus.SUCCEEDED to emptySet(),
            NotificationStatus.FAILED to emptySet(),
            NotificationStatus.DEACTIVATED to emptySet()
        )
    }

    /**
     * Returns true when the state machine allows a transition from -> to.
     */
    fun canTransition(from: NotificationStatus, to: NotificationStatus): Boolean {
        return ALLOWED_TRANSITIONS[from]?.contains(to) ?: false
    }

    private fun isTerminal(state: NotificationStatus): Boolean {
        return TERMINAL_STATES.contains(state)
    }

    private fun persist(notification: Notification): Notification {
        notification.updatedAt = Instant.now()
        return notificationRepository.save(notification)
    }

    private fun audit(notificationId: UUID?, action: String, detail: String?) {
        val log = AuditLog()
        log.notificationId = notificationId
        log.action = action
        log.detail = detail
        log.createdAt = Instant.now()
        auditLogRepository.save(log)
    }

    /**
     * Transition: RECEIVED -> (QUEUED_FOR_RETRY | DEACTIVATED)
     *
     * Decides based on the persisted retry_count whether to enqueue for
     * retry (retry_count < 3, HTTP 202) or to deactivate (retry_count >= 3,
     * HTTP 409).
     */
    fun onReceived(notification: Notification): TransitionResult {
        val current = notification.status

        if (isTerminal(current)) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already in terminal state ${current}; idempotent no-op."
            )
        }

        if (current != NotificationStatus.RECEIVED) {
            return TransitionResult.Rejected(
                fromState = current,
                attemptedState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 409,
                reason = "Expected state RECEIVED but was ${current}."
            )
        }

        return if (notification.retryCount < MAX_RETRIES) {
            enqueueForRetry(notification)
        } else {
            deactivateFromReceived(notification)
        }
    }

    private fun enqueueForRetry(notification: Notification): TransitionResult {
        if (!canTransition(NotificationStatus.RECEIVED, NotificationStatus.QUEUED_FOR_RETRY)) {
            return TransitionResult.Rejected(
                fromState = NotificationStatus.RECEIVED,
                attemptedState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 409,
                reason = "Transition RECEIVED -> QUEUED_FOR_RETRY not allowed."
            )
        }

        return try {
            notification.status = NotificationStatus.QUEUED_FOR_RETRY
            val saved = persist(notification)

            val backoff = retryQueuePublisher.computeBackoffSeconds(saved.retryCount)
            val message = RetryMessage(
                notificationId = saved.id,
                paymentId = saved.paymentId,
                accountNum = saved.accountNum,
                attempt = saved.retryCount,
                backoffSeconds = backoff
            )
            retryQueuePublisher.publish(message)

            audit(
                saved.id,
                "QUEUED_FOR_RETRY",
                "Enqueued for retry attempt=${saved.retryCount} backoffSeconds=${backoff}"
            )

            TransitionResult.Success(
                notification = saved,
                fromState = NotificationStatus.RECEIVED,
                toState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 202,
                message = "Accepted; queued for retry with backoff ${backoff}s."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to enqueue notification for retry: ${ex.message}",
                cause = ex
            )
        }
    }

    private fun deactivateFromReceived(notification: Notification): TransitionResult {
        if (!canTransition(NotificationStatus.RECEIVED, NotificationStatus.DEACTIVATED)) {
            return TransitionResult.Rejected(
                fromState = NotificationStatus.RECEIVED,
                attemptedState = NotificationStatus.DEACTIVATED,
                httpStatus = 409,
                reason = "Transition RECEIVED -> DEACTIVATED not allowed."
            )
        }

        return try {
            val deactivatedAccountId = deactivationService.deactivateAccount(notification.accountNum)
            val updated = deactivationService.deactivateAndFail(notification)

            audit(
                updated.id,
                "DEACTIVATED",
                "retry_count(${notification.retryCount}) >= max($MAX_RETRIES); " +
                    "account=${notification.accountNum} deactivatedAccountId=${deactivatedAccountId}"
            )

            TransitionResult.Success(
                notification = updated,
                fromState = NotificationStatus.RECEIVED,
                toState = updated.status,
                httpStatus = 409,
                message = "Retry limit reached; account deactivated and notification failed."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to deactivate account from RECEIVED: ${ex.message}",
                cause = ex
            )
        }
    }

    /**
     * Transition: QUEUED_FOR_RETRY -> PROCESSING
     *
     * Called when a worker consumes a retry message. Skips terminal states
     * for idempotency.
     */
    fun onWorkerConsumed(notification: Notification): TransitionResult {
        val current = notification.status

        if (isTerminal(current)) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already terminal (${current}); worker skips."
            )
        }

        if (current == NotificationStatus.PROCESSING) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already PROCESSING; idempotent replay."
            )
        }

        if (!canTransition(current, NotificationStatus.PROCESSING)) {
            return TransitionResult.Rejected(
                fromState = current,
                attemptedState = NotificationStatus.PROCESSING,
                httpStatus = 409,
                reason = "Transition ${current} -> PROCESSING not allowed."
            )
        }

        return try {
            notification.status = NotificationStatus.PROCESSING
            val saved = persist(notification)

            audit(saved.id, "PROCESSING", "Worker consumed message; processing started.")

            TransitionResult.Success(
                notification = saved,
                fromState = NotificationStatus.QUEUED_FOR_RETRY,
                toState = NotificationStatus.PROCESSING,
                httpStatus = 200,
                message = "Processing started."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to move notification to PROCESSING: ${ex.message}",
                cause = ex
            )
        }
    }

    /**
     * Transition: PROCESSING -> SUCCEEDED
     *
     * Processing and downstream publish succeeded.
     */
    fun onProcessingSucceeded(notification: Notification): TransitionResult {
        val current = notification.status

        if (isTerminal(current)) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already terminal (${current}); success no-op."
            )
        }

        if (!canTransition(current, NotificationStatus.SUCCEEDED)) {
            return TransitionResult.Rejected(
                fromState = current,
                attemptedState = NotificationStatus.SUCCEEDED,
                httpStatus = 409,
                reason = "Transition ${current} -> SUCCEEDED not allowed."
            )
        }

        return try {
            notification.status = NotificationStatus.SUCCEEDED
            val saved = persist(notification)

            downstreamPublisher.publishResult(
                DownstreamResultMessage(
                    notificationId = saved.id,
                    paymentId = saved.paymentId,
                    accountNum = saved.accountNum,
                    status = NotificationStatus.SUCCEEDED
                )
            )

            audit(saved.id, "SUCCEEDED", "Processing and downstream publish succeeded.")

            TransitionResult.Success(
                notification = saved,
                fromState = NotificationStatus.PROCESSING,
                toState = NotificationStatus.SUCCEEDED,
                httpStatus = 200,
                message = "Processing succeeded; result published."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to finalize SUCCEEDED: ${ex.message}",
                cause = ex
            )
        }
    }

    /**
     * Transition: PROCESSING -> (QUEUED_FOR_RETRY | DEACTIVATED)
     *
     * Transient failure during processing. Increments retry_count; if the
     * incremented value stays below max, re-enqueue with next backoff; if it
     * reaches the max, deactivate the account and optionally route to DLQ.
     */
    fun onProcessingTransientFailure(
        notification: Notification,
        failureReason: String
    ): TransitionResult {
        val current = notification.status

        if (isTerminal(current)) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already terminal (${current}); transient failure ignored."
            )
        }

        if (current != NotificationStatus.PROCESSING) {
            return TransitionResult.Rejected(
                fromState = current,
                attemptedState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 409,
                reason = "Transient failure expected state PROCESSING but was ${current}."
            )
        }

        notification.retryCount = notification.retryCount + 1

        return if (notification.retryCount < MAX_RETRIES) {
            reEnqueueFromProcessing(notification, failureReason)
        } else {
            deactivateFromProcessing(notification, failureReason)
        }
    }

    private fun reEnqueueFromProcessing(
        notification: Notification,
        failureReason: String
    ): TransitionResult {
        if (!canTransition(NotificationStatus.PROCESSING, NotificationStatus.QUEUED_FOR_RETRY)) {
            return TransitionResult.Rejected(
                fromState = NotificationStatus.PROCESSING,
                attemptedState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 409,
                reason = "Transition PROCESSING -> QUEUED_FOR_RETRY not allowed."
            )
        }

        return try {
            notification.status = NotificationStatus.QUEUED_FOR_RETRY
            val saved = persist(notification)

            val backoff = retryQueuePublisher.computeBackoffSeconds(saved.retryCount)
            val message = RetryMessage(
                notificationId = saved.id,
                paymentId = saved.paymentId,
                accountNum = saved.accountNum,
                attempt = saved.retryCount,
                backoffSeconds = backoff
            )
            retryQueuePublisher.publish(message)

            audit(
                saved.id,
                "QUEUED_FOR_RETRY",
                "Transient failure re-enqueued attempt=${saved.retryCount} " +
                    "backoffSeconds=${backoff} reason=${failureReason}"
            )

            TransitionResult.Success(
                notification = saved,
                fromState = NotificationStatus.PROCESSING,
                toState = NotificationStatus.QUEUED_FOR_RETRY,
                httpStatus = 202,
                message = "Transient failure; re-enqueued with backoff ${backoff}s."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to re-enqueue after transient failure: ${ex.message}",
                cause = ex
            )
        }
    }

    private fun deactivateFromProcessing(
        notification: Notification,
        failureReason: String
    ): TransitionResult {
        if (!canTransition(NotificationStatus.PROCESSING, NotificationStatus.DEACTIVATED)) {
            return TransitionResult.Rejected(
                fromState = NotificationStatus.PROCESSING,
                attemptedState = NotificationStatus.DEACTIVATED,
                httpStatus = 409,
                reason = "Transition PROCESSING -> DEACTIVATED not allowed."
            )
        }

        return try {
            val deactivatedAccountId = deactivationService.deactivateAccount(notification.accountNum)
            val updated = deactivationService.deactivateAndFail(notification)

            val backoff = retryQueuePublisher.computeBackoffSeconds(updated.retryCount)
            retryQueuePublisher.sendToDlq(
                RetryMessage(
                    notificationId = updated.id,
                    paymentId = updated.paymentId,
                    accountNum = updated.accountNum,
                    attempt = updated.retryCount,
                    backoffSeconds = backoff
                ),
                "Retry exhausted (retry_count=${updated.retryCount} >= $MAX_RETRIES): $failureReason"
            )

            audit(
                updated.id,
                "DEACTIVATED",
                "Retry exhausted after increment (retry_count=${updated.retryCount}); " +
                    "account=${updated.accountNum} deactivatedAccountId=${deactivatedAccountId}; " +
                    "routed context to DLQ. reason=${failureReason}"
            )

            TransitionResult.Success(
                notification = updated,
                fromState = NotificationStatus.PROCESSING,
                toState = updated.status,
                httpStatus = 409,
                message = "Retry exhausted; account deactivated and context routed to DLQ."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to deactivate from PROCESSING: ${ex.message}",
                cause = ex
            )
        }
    }

    /**
     * Transition: PROCESSING -> FAILED
     *
     * Permanent / poison failure. Marks FAILED and sends the message to DLQ.
     */
    fun onProcessingPermanentFailure(
        notification: Notification,
        failureReason: String
    ): TransitionResult {
        val current = notification.status

        if (isTerminal(current)) {
            return TransitionResult.NoOp(
                notification = notification,
                currentState = current,
                httpStatus = 200,
                message = "Notification already terminal (${current}); permanent failure ignored."
            )
        }

        if (!canTransition(current, NotificationStatus.FAILED)) {
            return TransitionResult.Rejected(
                fromState = current,
                attemptedState = NotificationStatus.FAILED,
                httpStatus = 409,
                reason = "Transition ${current} -> FAILED not allowed."
            )
        }

        return try {
            notification.status = NotificationStatus.FAILED
            val saved = persist(notification)

            val backoff = retryQueuePublisher.computeBackoffSeconds(saved.retryCount)
            retryQueuePublisher.sendToDlq(
                RetryMessage(
                    notificationId = saved.id,
                    paymentId = saved.paymentId,
                    accountNum = saved.accountNum,
                    attempt = saved.retryCount,
                    backoffSeconds = backoff
                ),
                "Permanent/poison failure: $failureReason"
            )

            audit(
                saved.id,
                "FAILED",
                "Permanent/poison failure; sent to DLQ. reason=${failureReason}"
            )

            TransitionResult.Success(
                notification = saved,
                fromState = NotificationStatus.PROCESSING,
                toState = NotificationStatus.FAILED,
                httpStatus = 422,
                message = "Permanent failure; notification marked FAILED and sent to DLQ."
            )
        } catch (ex: Exception) {
            TransitionResult.Failure(
                notification = notification,
                httpStatus = 500,
                reason = "Failed to finalize FAILED: ${ex.message}",
                cause = ex
            )
        }
    }
}
