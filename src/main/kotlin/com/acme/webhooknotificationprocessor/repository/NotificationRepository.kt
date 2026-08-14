package com.acme.webhooknotificationprocessor.repository

import com.acme.webhooknotificationprocessor.domain.NotificationEntity
import com.acme.webhooknotificationprocessor.domain.NotificationState
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.stereotype.Repository
import jakarta.persistence.LockModeType
import java.time.Instant
import java.util.Optional

/**
 * Persistence layer for payment webhook notifications.
 *
 * Backing store: PostgreSQL with encryption at rest and indexed writes (<20ms target).
 *
 * Responsibilities:
 *  - Store notifications, processing state, retry_count.
 *  - Support idempotency dedupe via composite key (notification_id, event_type).
 *  - Provide durable unique-constraint backing for the Redis hot cache.
 *
 * Idempotency:
 *  - Composite key = (notification_id, event_type). A unique constraint on the
 *    entity guarantees exactly-once semantics at the durable layer.
 */
@Repository
interface NotificationRepository : JpaRepository<NotificationEntity, Long> {

    /**
     * Durable idempotency lookup by composite key (notification_id, event_type).
     * Used by IdempotencyService as the PostgreSQL-backed dedupe check.
     */
    fun findByNotificationIdAndEventType(
        notificationId: String,
        eventType: String
    ): Optional<NotificationEntity>

    /**
     * Fast existence check for the durable dedupe path.
     */
    fun existsByNotificationIdAndEventType(
        notificationId: String,
        eventType: String
    ): Boolean

    /**
     * Retrieve by the raw notification id (may be non-unique across event types).
     */
    fun findByNotificationId(notificationId: String): List<NotificationEntity>

    /**
     * Retrieve by the payment id — the business primary correlation key.
     */
    fun findByPaymentId(paymentId: String): List<NotificationEntity>

    /**
     * All notifications currently in a given processing state.
     */
    fun findByState(state: NotificationState): List<NotificationEntity>

    /**
     * Notifications eligible for retry: still in a retryable state and below the
     * max retry threshold (business rule: retry_count < 3).
     */
    fun findByStateAndRetryCountLessThan(
        state: NotificationState,
        retryCount: Int
    ): List<NotificationEntity>

    /**
     * Notifications that have exhausted retries (business rule: retry_count >= 3).
     * Candidates for the terminal DLQ flow.
     */
    fun findByRetryCountGreaterThanEqual(retryCount: Int): List<NotificationEntity>

    /**
     * Notifications stuck in-flight past their visibility timeout — used by the
     * worker/reaper to re-drive transient processing failures.
     */
    fun findByStateAndUpdatedAtBefore(
        state: NotificationState,
        threshold: Instant
    ): List<NotificationEntity>

    /**
     * Pessimistic lock a row for safe concurrent state transitions in the worker.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT n FROM NotificationEntity n WHERE n.id = :id")
    fun findByIdForUpdate(@Param("id") id: Long): Optional<NotificationEntity>

    /**
     * Atomic retry-count increment with state transition; avoids read-modify-write races.
     */
    @Modifying
    @Query(
        """
        UPDATE NotificationEntity n
           SET n.retryCount = n.retryCount + 1,
               n.state = :state,
               n.updatedAt = :updatedAt
         WHERE n.id = :id
        """
    )
    fun incrementRetryCount(
        @Param("id") id: Long,
        @Param("state") state: NotificationState,
        @Param("updatedAt") updatedAt: Instant
    ): Int

    /**
     * Atomic terminal-state marking (used by the DLQ / terminal failure flow).
     */
    @Modifying
    @Query(
        """
        UPDATE NotificationEntity n
           SET n.state = :state,
               n.failureReason = :failureReason,
               n.updatedAt = :updatedAt
         WHERE n.id = :id
        """
    )
    fun markState(
        @Param("id") id: Long,
        @Param("state") state: NotificationState,
        @Param("failureReason") failureReason: String?,
        @Param("updatedAt") updatedAt: Instant
    ): Int

    /**
     * Operational metric backing DLQ depth alarms (DLQ depth > 0).
     */
    fun countByState(state: NotificationState): Long
}
