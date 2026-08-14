package com.acme.webhooknotificationprocessor.statemachine

import com.acme.webhooknotificationprocessor.service.SignatureValidator
import com.acme.webhooknotificationprocessor.service.IdempotencyService
import com.acme.webhooknotificationprocessor.service.AccountService
import com.acme.webhooknotificationprocessor.service.SmsService
import com.acme.webhooknotificationprocessor.service.AuditService
import com.acme.webhooknotificationprocessor.config.RetryQueue
import com.acme.webhooknotificationprocessor.config.EventBus
import com.acme.webhooknotificationprocessor.config.DeadLetterQueue
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.Logger
import org.slf4j.LoggerFactory

/**
 * States for the Retry-Based webhook notification processing state machine.
 */
enum class NotificationState {
    RECEIVED,
    VALIDATED,
    PROCESSING,
    RETRY_ELIGIBLE,
    QUEUED_FOR_RETRY,
    DEACTIVATED,
    SUCCESS,
    FAILED
}

/**
 * Triggers that drive transitions in the state machine.
 */
sealed class NotificationTrigger {
    object SignatureValidAndPaymentPresent : NotificationTrigger()
    object InvalidSignatureOrMissingPaymentId : NotificationTrigger()
    object WorkerDequeuesMessage : NotificationTrigger()
    object BusinessLogicCompletes : NotificationTrigger()
    data class TransientFailure(val retryCount: Int) : NotificationTrigger()
    data class RetryEligible(val retryCount: Int) : NotificationTrigger()
    object DelayElapsedAndRedelivered : NotificationTrigger()
    data class RetriesExhausted(val retryCount: Int) : NotificationTrigger()
    object TerminalFlowComplete : NotificationTrigger()
}

/**
 * Result of attempting a transition.
 */
sealed class TransitionResult {
    data class Success(
        val fromState: NotificationState,
        val toState: NotificationState,
        val httpStatus: Int,
        val message: String
    ) : TransitionResult()

    data class Rejected(
        val currentState: NotificationState,
        val trigger: NotificationTrigger,
        val reason: String
    ) : TransitionResult()

    data class Error(
        val currentState: NotificationState,
        val cause: Throwable
    ) : TransitionResult()
}

/**
 * Mutable context carried alongside the state machine for a single notification.
 */
data class NotificationContext(
    val notificationId: String,
    val eventType: String,
    var retryCount: Int = 0,
    var accountId: String? = null,
    var nextBackoffMillis: Long = 0L
)

/**
 * Retry-Based state machine for webhook notification processing.
 */
class NotificationStateMachine(
    private val context: NotificationContext,
    private val signatureValidator: SignatureValidator,
    private val idempotencyService: IdempotencyService,
    private val accountService: AccountService,
    private val smsService: SmsService,
    private val auditService: AuditService,
    private val retryQueue: RetryQueue,
    private val eventBus: EventBus,
    private val deadLetterQueue: DeadLetterQueue,
    private val notificationRepository: NotificationRepository,
    initialState: NotificationState = NotificationState.RECEIVED
) {

    private val log: Logger = LoggerFactory.getLogger(NotificationStateMachine::class.java)

    companion object {
        const val MAX_RETRIES: Int = 3
        private val BACKOFF_SCHEDULE_MILLIS: List<Long> = listOf(1000L, 2000L, 4000L, 8000L)
    }

    var currentState: NotificationState = initialState
        private set

    /**
     * Attempt a transition from the current state given a trigger.
     */
    fun handle(trigger: NotificationTrigger): TransitionResult {
        return try {
            when (currentState) {
                NotificationState.RECEIVED -> handleReceived(trigger)
                NotificationState.VALIDATED -> handleValidated(trigger)
                NotificationState.PROCESSING -> handleProcessing(trigger)
                NotificationState.RETRY_ELIGIBLE -> handleRetryEligible(trigger)
                NotificationState.QUEUED_FOR_RETRY -> handleQueuedForRetry(trigger)
                NotificationState.DEACTIVATED -> handleDeactivated(trigger)
                NotificationState.SUCCESS -> rejectTerminal(trigger)
                NotificationState.FAILED -> rejectTerminal(trigger)
            }
        } catch (ex: Exception) {
            log.error("Error handling trigger {} in state {}", trigger, currentState, ex)
            TransitionResult.Error(currentState, ex)
        }
    }

    private fun handleReceived(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.SignatureValidAndPaymentPresent -> {
                notificationRepository.save(context.notificationId, context.eventType)
                idempotencyService.writeRecord(context.notificationId, context.eventType)
                transitionTo(
                    NotificationState.VALIDATED,
                    httpStatus = 200,
                    message = "Notification persisted; idempotency record written."
                )
            }
            is NotificationTrigger.InvalidSignatureOrMissingPaymentId -> {
                transitionTo(
                    NotificationState.FAILED,
                    httpStatus = 400,
                    message = "Invalid signature or missing payment id; not enqueued."
                )
            }
            else -> reject(trigger, "No transition from RECEIVED for trigger.")
        }
    }

    private fun handleValidated(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.WorkerDequeuesMessage -> {
                if (idempotencyService.isDuplicate(context.notificationId, context.eventType)) {
                    log.info("Duplicate detected for {} / {}", context.notificationId, context.eventType)
                    transitionTo(
                        NotificationState.SUCCESS,
                        httpStatus = 200,
                        message = "Duplicate notification; returned cached idempotent response."
                    )
                } else {
                    transitionTo(
                        NotificationState.PROCESSING,
                        httpStatus = 200,
                        message = "Worker dequeued message; re-checked idempotency and evaluating rules."
                    )
                }
            }
            else -> reject(trigger, "No transition from VALIDATED for trigger.")
        }
    }

    private fun handleProcessing(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.BusinessLogicCompletes -> {
                idempotencyService.cacheResult(context.notificationId, context.eventType)
                eventBus.publish("notification.processed", context.notificationId)
                transitionTo(
                    NotificationState.SUCCESS,
                    httpStatus = 202,
                    message = "Business logic completed; result cached and event published."
                )
            }
            is NotificationTrigger.TransientFailure -> {
                if (trigger.retryCount < MAX_RETRIES) {
                    context.retryCount = trigger.retryCount
                    context.nextBackoffMillis = computeBackoff(trigger.retryCount)
                    transitionTo(
                        NotificationState.RETRY_ELIGIBLE,
                        httpStatus = 202,
                        message = "Transient failure; computed backoff of ${context.nextBackoffMillis}ms."
                    )
                } else {
                    executeTerminalFlow()
                }
            }
            is NotificationTrigger.RetriesExhausted -> {
                context.retryCount = trigger.retryCount
                executeTerminalFlow()
            }
            else -> reject(trigger, "No transition from PROCESSING for trigger.")
        }
    }

    private fun handleRetryEligible(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.RetryEligible -> {
                if (trigger.retryCount < MAX_RETRIES) {
                    val delay = computeBackoff(trigger.retryCount)
                    context.nextBackoffMillis = delay
                    retryQueue.enqueue(context.notificationId, delay)
                    context.retryCount = trigger.retryCount + 1
                    transitionTo(
                        NotificationState.QUEUED_FOR_RETRY,
                        httpStatus = 202,
                        message = "Enqueued to RetryQueue with ${delay}ms delay; retry_count=${context.retryCount}."
                    )
                } else {
                    reject(trigger, "Retry count exhausted while RETRY_ELIGIBLE.")
                }
            }
            else -> reject(trigger, "No transition from RETRY_ELIGIBLE for trigger.")
        }
    }

    private fun handleQueuedForRetry(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.DelayElapsedAndRedelivered -> {
                transitionTo(
                    NotificationState.PROCESSING,
                    httpStatus = 200,
                    message = "Delay elapsed and message redelivered; reprocessing."
                )
            }
            else -> reject(trigger, "No transition from QUEUED_FOR_RETRY for trigger.")
        }
    }

    private fun handleDeactivated(trigger: NotificationTrigger): TransitionResult {
        return when (trigger) {
            is NotificationTrigger.TerminalFlowComplete -> {
                notificationRepository.markFailed(context.notificationId)
                deadLetterQueue.route(context.notificationId)
                eventBus.publish("notification.failed", context.notificationId)
                transitionTo(
                    NotificationState.FAILED,
                    httpStatus = 409,
                    message = "Terminal flow complete; routed to DLQ and marked FAILED."
                )
            }
            else -> reject(trigger, "No transition from DEACTIVATED for trigger.")
        }
    }

    private fun executeTerminalFlow(): TransitionResult {
        val accountId = context.accountId
        if (accountId != null) {
            accountService.deactivate(accountId)
            smsService.send(accountId, "Your account has been deactivated due to repeated failures.")
        }
        auditService.record(context.notificationId, "Retries exhausted; account deactivated.")
        return transitionTo(
            NotificationState.DEACTIVATED,
            httpStatus = 409,
            message = "Retries exhausted; account deactivated, SMS sent, audit trail written."
        )
    }

    private fun computeBackoff(retryCount: Int): Long {
        val index = retryCount.coerceIn(0, BACKOFF_SCHEDULE_MILLIS.size - 1)
        return BACKOFF_SCHEDULE_MILLIS[index]
    }

    private fun transitionTo(
        target: NotificationState,
        httpStatus: Int,
        message: String
    ): TransitionResult {
        val from = currentState
        currentState = target
        log.info("Transition {} -> {} (http={}): {}", from, target, httpStatus, message)
        return TransitionResult.Success(from, target, httpStatus, message)
    }

    private fun reject(trigger: NotificationTrigger, reason: String): TransitionRes
