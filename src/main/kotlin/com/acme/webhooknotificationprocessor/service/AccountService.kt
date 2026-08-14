package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Domain service responsible for account lifecycle operations triggered by
 * webhook notification processing.
 *
 * Terminal-flow responsibility: when a notification's retry_count reaches the
 * configured threshold (>= 3), the associated account is deactivated. The
 * operation is idempotent so repeated invocations (at-least-once delivery)
 * produce no additional side effects.
 */
@Service
class AccountService(
    private val notificationRepository: NotificationRepository
) {

    private companion object {
        private val log = LoggerFactory.getLogger(AccountService::class.java)
        private const val RETRY_THRESHOLD = 3
    }

    /**
     * Deactivate the account tied to a notification once the retry threshold is
     * reached. Idempotent: if the account is already deactivated, this is a no-op.
     *
     * @param accountId the identifier of the account to deactivate
     * @param retryCount the current retry_count of the originating notification
     * @return true if a state transition occurred, false if it was a no-op
     */
    @Transactional
    fun deactivateAccountIfRetriesExhausted(accountId: String, retryCount: Int): Boolean {
        if (retryCount < RETRY_THRESHOLD) {
            log.debug(
                "Retry count {} below threshold {} for account {}; no deactivation performed.",
                retryCount, RETRY_THRESHOLD, accountId
            )
            return false
        }

        return deactivateAccount(accountId)
    }

    /**
     * Idempotently deactivate an account. Safe to call multiple times; only the
     * first successful transition mutates state and returns true.
     *
     * @param accountId the identifier of the account to deactivate
     * @return true if this call performed the deactivation, false if already inactive
     */
    @Transactional
    fun deactivateAccount(accountId: String): Boolean {
        if (accountId.isBlank()) {
            log.warn("Received blank accountId for deactivation; skipping.")
            return false
        }

        val alreadyInactive = notificationRepository.isAccountInactive(accountId)
        if (alreadyInactive) {
            log.info("Account {} already inactive; deactivation is a no-op.", accountId)
            return false
        }

        val updated = notificationRepository.deactivateAccount(accountId)
        if (updated) {
            log.info("Account {} deactivated due to exhausted retries.", accountId)
        } else {
            log.warn(
                "Deactivation of account {} affected no rows; treating as no-op (idempotent).",
                accountId
            )
        }
        return updated
    }

    /**
     * Convenience check used by callers to determine whether the terminal flow
     * should fire for a given retry count.
     */
    fun retriesExhausted(retryCount: Int): Boolean = retryCount >= RETRY_THRESHOLD
}
