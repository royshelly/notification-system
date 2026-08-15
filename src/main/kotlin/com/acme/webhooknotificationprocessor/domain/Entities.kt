package com.acme.webhooknotificationprocessor.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Index
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

enum class NotificationStatus {
    RECEIVED,
    PROCESSING,
    QUEUED_FOR_RETRY,
    SUCCEEDED,
    FAILED,
    DEACTIVATED
}

@Entity
@Table(
    name = "notifications",
    indexes = [
        Index(name = "ux_notifications_payment_id", columnList = "payment_id", unique = true),
        Index(name = "ix_notifications_status", columnList = "status")
    ]
)
class Notification {
    @Id
    @Column(name = "id", nullable = false, updatable = false)
    var id: UUID = UUID.randomUUID()

    @Column(name = "payment_id", nullable = false, length = 128)
    lateinit var paymentId: String

    @Column(name = "event_type", nullable = false, length = 64)
    lateinit var eventType: String

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    var status: NotificationStatus = NotificationStatus.RECEIVED

    @Column(name = "account_num", nullable = false, length = 128)
    lateinit var accountNum: String

    @Column(name = "retry_count", nullable = false)
    var retryCount: Int = 0

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant = Instant.now()

    @Column(name = "updated_at", nullable = false)
    var updatedAt: Instant = Instant.now()
}

@Entity
@Table(
    name = "accounts",
    indexes = [
        Index(name = "ux_accounts_owner_phone", columnList = "owner_phone", unique = true)
    ]
)
class Account {
    @Id
    @Column(name = "id", nullable = false, updatable = false)
    var id: UUID = UUID.randomUUID()

    @Column(name = "owner_phone", nullable = false, length = 32)
    lateinit var ownerPhone: String

    @Column(name = "active", nullable = false)
    var active: Boolean = true

    @Column(name = "deactivated_at", nullable = true)
    var deactivatedAt: Instant? = null
}

@Entity
@Table(
    name = "audit_log",
    indexes = [
        Index(name = "ix_audit_notification", columnList = "notification_id")
    ]
)
class AuditLog {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id", nullable = false, updatable = false)
    var id: Long = 0

    @Column(name = "notification_id", nullable = true)
    var notificationId: UUID? = null

    @Column(name = "action", nullable = false, length = 64)
    lateinit var action: String

    @Column(name = "detail", nullable = true, columnDefinition = "text")
    var detail: String? = null

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant = Instant.now()
}
