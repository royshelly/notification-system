package com.acme.webhooknotificationprocessor.repository

import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.util.Optional
import java.util.UUID

@Repository
interface NotificationRepository : JpaRepository<Notification, UUID> {

    /**
     * Look up an existing notification by its business key (payment_id).
     * Used to support idempotent replay handling: when a duplicate delivery
     * triggers a unique-constraint violation on insert (ux_notifications_payment_id),
     * callers re-read the persisted notification and return its current status.
     */
    fun findByPaymentId(paymentId: String): Optional<Notification>

    /**
     * Retrieve all notifications currently in the given status.
     * Useful for reconciliation jobs and for workers that must skip
     * terminal states (SUCCEEDED, FAILED, DEACTIVATED).
     */
    fun findByStatus(status: NotificationStatus): List<Notification>
}
