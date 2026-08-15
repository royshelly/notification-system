package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.domain.Account
import com.acme.webhooknotificationprocessor.domain.AuditLog
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.repository.AccountRepository
import com.acme.webhooknotificationprocessor.repository.AuditLogRepository
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

/**
 * Domain service that enforces the `retry_count >= 3` business rule:
 * within a single PostgreSQL transaction it deactivates the account,
 * writes an audit trail entry, and marks the notification terminal.
 */
@Service
class DeactivationService(
    private val accountRepository: AccountRepository,
    private val auditLogRepository: AuditLogRepository,
    private val notificationRepository: NotificationRepository
) {

    private val log = LoggerFactory.getLogger(DeactivationService::class.java)

    /**
     * Executes the full `retry_count >= 3` handling in one transaction:
     * 1. Deactivate the associated account.
     * 2. Log to the audit trail.
     * 3. Mark the notification as DEACTIVATED (terminal/failed state).
     */
    @Transactional
    fun deactivateAndFail(notification: Notification): Notification {
        log.info(
            "Handling retry-exhausted notification id={} paymentId={} accountNum={} retryCount={}",
            notification.id,
            notification.paymentId,
            notification.accountNum,
            notification.retryCount
        )

        val deactivatedAccountId = deactivateAccount(notification.accountNum)

        val audit = AuditLog().apply {
            this.notificationId = notification.id
            this.action = "ACCOUNT_DEACTIVATED"
            this.detail = buildAuditDetail(notification, deactivatedAccountId)
            this.createdAt = Instant.now()
        }
        auditLogRepository.save(audit)

        notification.status = NotificationStatus.DEACTIVATED
        notification.updatedAt = Instant.now()
        val saved = notificationRepository.save(notification)

        log.info(
            "Notification id={} marked DEACTIVATED; audit logged (accountId={})",
            saved.id,
            deactivatedAccountId
        )
        return saved
    }

    /**
     * Deactivates the account identified by [accountNum] (looked up by owner phone).
     * Sets active=false and deactivated_at=now. Returns the account id, or null
     * if no account was found (idempotent no-op in that case).
     */
    @Transactional
    fun deactivateAccount(accountNum: String): UUID? {
        val accountOpt = accountRepository.findByOwnerPhone(accountNum)
        if (accountOpt.isEmpty) {
            log.warn("No account found for accountNum={}; skipping deactivation", accountNum)
            return null
        }

        val account: Account = accountOpt.get()
        if (!account.active) {
            log.info("Account id={} already inactive; deactivation is idempotent no-op", account.id)
            return account.id
        }

        account.active = false
        account.deactivatedAt = Instant.now()
        val saved = accountRepository.save(account)

        log.info("Account id={} (accountNum={}) deactivated", saved.id, accountNum)
        return saved.id
    }

    private fun buildAuditDetail(notification: Notification, accountId: UUID?): String {
        return "Account deactivated after retry exhaustion. " +
            "paymentId=${notification.paymentId}, " +
            "accountNum=${notification.accountNum}, " +
            "retryCount=${notification.retryCount}, " +
            "accountId=${accountId ?: "NOT_FOUND"}"
    }
}
