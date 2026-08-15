package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.domain.Account
import com.acme.webhooknotificationprocessor.domain.AuditLog
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.repository.AccountRepository
import com.acme.webhooknotificationprocessor.repository.AuditLogRepository
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.Optional
import java.util.UUID

class DeactivationServiceTest {

    private lateinit var accountRepository: AccountRepository
    private lateinit var auditLogRepository: AuditLogRepository
    private lateinit var notificationRepository: NotificationRepository
    private lateinit var service: DeactivationService

    @BeforeEach
    fun setUp() {
        accountRepository = mockk(relaxed = true)
        auditLogRepository = mockk(relaxed = true)
        notificationRepository = mockk(relaxed = true)
        service = DeactivationService(accountRepository, auditLogRepository, notificationRepository)
    }

    private fun buildNotification(
        accountNum: String = "+15551234567",
        retryCount: Int = 3
    ): Notification {
        return Notification().apply {
            this.id = UUID.randomUUID()
            this.paymentId = "pay-123"
            this.eventType = "payment.succeeded"
            this.accountNum = accountNum
            this.retryCount = retryCount
            this.status = NotificationStatus.PROCESSING
        }
    }

    private fun buildAccount(active: Boolean = true, phone: String = "+15551234567"): Account {
        return Account().apply {
            this.id = UUID.randomUUID()
            this.ownerPhone = phone
            this.active = active
            this.deactivatedAt = null
        }
    }

    @Test
    fun `deactivateAccount returns null when no account found`() {
        every { accountRepository.findByOwnerPhone("nope") } returns Optional.empty()

        val result = service.deactivateAccount("nope")

        assertNull(result)
        verify(exactly = 0) { accountRepository.save(any()) }
    }

    @Test
    fun `deactivateAccount is idempotent no-op when already inactive`() {
        val account = buildAccount(active = false)
        every { accountRepository.findByOwnerPhone(account.ownerPhone) } returns Optional.of(account)

        val result = service.deactivateAccount(account.ownerPhone)

        assertEquals(account.id, result)
        verify(exactly = 0) { accountRepository.save(any()) }
    }

    @Test
    fun `deactivateAccount deactivates active account and returns id`() {
        val account = buildAccount(active = true)
        every { accountRepository.findByOwnerPhone(account.ownerPhone) } returns Optional.of(account)
        every { accountRepository.save(any()) } answers { firstArg() }

        val result = service.deactivateAccount(account.ownerPhone)

        assertEquals(account.id, result)
        assertFalse(account.active)
        assertNotNull(account.deactivatedAt)
        verify(exactly = 1) { accountRepository.save(account) }
    }

    @Test
    fun `deactivateAndFail deactivates account writes audit and marks notification DEACTIVATED`() {
        val notification = buildNotification()
        val account = buildAccount(active = true, phone = notification.accountNum)

        every { accountRepository.findByOwnerPhone(notification.accountNum) } returns Optional.of(account)
        every { accountRepository.save(any()) } answers { firstArg() }
        every { auditLogRepository.save(any()) } answers { firstArg() }
        every { notificationRepository.save(any()) } answers { firstArg() }

        val auditSlot = slot<AuditLog>()

        val result = service.deactivateAndFail(notification)

        assertEquals(NotificationStatus.DEACTIVATED, result.status)
        assertEquals(notification.id, result.id)

        verify(exactly = 1) { accountRepository.save(account) }
        verify(exactly = 1) { auditLogRepository.save(capture(auditSlot)) }
        verify(exactly = 1) { notificationRepository.save(notification) }

        val audit = auditSlot.captured
        assertEquals("ACCOUNT_DEACTIVATED", audit.action)
        assertEquals(notification.id, audit.notificationId)
        assertTrue(audit.detail!!.contains("paymentId=${notification.paymentId}"))
        assertTrue(audit.detail!!.contains("accountId=${account.id}"))
    }

    @Test
    fun `deactivateAndFail records NOT_FOUND in audit when account missing`() {
        val notification = buildNotification()

        every { accountRepository.findByOwnerPhone(notification.accountNum) } returns Optional.empty()
        every { auditLogRepository.save(any()) } answers { firstArg() }
        every { notificationRepository.save(any()) } answers { firstArg() }

        val auditSlot = slot<AuditLog>()

        val result = service.deactivateAndFail(notification)

        assertEquals(NotificationStatus.DEACTIVATED, result.status)
        verify(exactly = 0) { accountRepository.save(any()) }
        verify(exactly = 1) { auditLogRepository.save(capture(auditSlot)) }
        verify(exactly = 1) { notificationRepository.save(notification) }

        assertTrue(auditSlot.captured.detail!!.contains("accountId=NOT_FOUND"))
    }

    @Test
    fun `deactivateAndFail with already inactive account still logs account id`() {
        val notification = buildNotification()
        val account = buildAccount(active = false, phone = notification.accountNum)

        every { accountRepository.findByOwnerPhone(notification.accountNum) } returns Optional.of(account)
        every { auditLogRepository.save(any()) } answers { firstArg() }
        every { notificationRepository.save(any()) } answers { firstArg() }

        val auditSlot = slot<AuditLog>()

        service.deactivateAndFail(notification)

        verify(exactly = 0) { accountRepository.save(any()) }
        verify(exactly = 1) { auditLogRepository.save(capture(auditSlot)) }
        assertTrue(auditSlot.captured.detail!!.contains("accountId=${account.id}"))
    }
}
