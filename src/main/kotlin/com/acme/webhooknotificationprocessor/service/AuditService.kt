package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

/**
 * Domain service responsible for appending immutable audit-trail records
 * whenever a notification permanently fails or an account is deactivated
 * as part of the terminal (retry_count >= 3) flow.
 *
 * Audit records are append-only: existing rows are never mutated or deleted.
 */
@Service
class AuditService(
    private val notificationRepository: NotificationRepository
) {

    private val logger = LoggerFactory.getLogger(AuditService::class.java)

    /**
     * Records a terminal failure for a notification. Called from the terminal flow
     * after retries have been exhausted (retry_count >= 3).
     */
    @Transactional
    fun recordFailure(
        notificationId: String,
        eventType: String,
        reason: String,
        retryCount: Int
    ) {
        logger.info(
            "Appending FAILURE audit record: notificationId={}, eventType={}, retryCount={}, reason={}",
            notificationId, eventType, retryCount, reason
        )

        val entry = AuditTrailEntry(
            notificationId = notificationId,
            eventType = eventType,
            action = AuditAction.FAILURE,
            detail = reason,
            retryCount = retryCount,
            occurredAt = Instant.now()
        )

        persist(entry)
    }

    /**
     * Records an account deactivation performed during the terminal flow.
     */
    @Transactional
    fun recordDeactivation(
        notificationId: String,
        eventType: String,
        accountId: String,
        reason: String
    ) {
        logger.info(
            "Appending DEACTIVATION audit record: notificationId={}, eventType={}, accountId={}, reason={}",
            notificationId, eventType, accountId, reason
        )

        val entry = AuditTrailEntry(
            notificationId = notificationId,
            eventType = eventType,
            action = AuditAction.DEACTIVATION,
            detail = "accountId=$accountId; reason=$reason",
            retryCount = null,
            occurredAt = Instant.now()
        )

        persist(entry)
    }

    /**
     * Persists an immutable audit-trail entry. Any persistence failure is logged
     * and rethrown so the enclosing transaction rolls back and the caller can
     * react (e.g. route the message to the DLQ).
     */
    private fun persist(entry: AuditTrailEntry) {
        try {
            notificationRepository.appendAudit(
                notificationId = entry.notificationId,
                eventType = entry.eventType,
                action = entry.action.name,
                detail = entry.detail,
                retryCount = entry.retryCount,
                occurredAt = entry.occurredAt
            )
            logger.debug("Audit record persisted successfully: {}", entry)
        } catch (ex: Exception) {
            logger.error(
                "Failed to persist audit record for notificationId={}, eventType={}, action={}",
                entry.notificationId, entry.eventType, entry.action, ex
            )
            throw ex
        }
    }

    /**
     * Immutable value describing a single audit-trail record.
     */
    data class AuditTrailEntry(
        val notificationId: String,
        val eventType: String,
        val action: AuditAction,
        val detail: String,
        val retryCount: Int?,
        val occurredAt: Instant
    )

    enum class AuditAction {
        FAILURE,
        DEACTIVATION
    }
}
