package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import com.acme.webhooknotificationprocessor.dto.RetryMessage
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.dao.DataIntegrityViolationException
import java.util.Optional
import java.util.UUID

class WebhookIngestServiceTest {

    private lateinit var notificationValidator: NotificationValidator
    private lateinit var notificationRepository: NotificationRepository
    private lateinit var retryQueuePublisher: RetryQueuePublisher
    private lateinit var deactivationService: DeactivationService
    private lateinit var service: WebhookIngestService

    @BeforeEach
    fun setUp() {
        notificationValidator = mockk(relaxed = true)
        notificationRepository = mockk(relaxed = true)
        retryQueuePublisher = mockk(relaxed = true)
        deactivationService = mockk(relaxed = true)
        service = WebhookIngestService(
            notificationValidator,
            notificationRepository,
            retryQueuePublisher,
            deactivationService
        )
    }

    private fun request(
        paymentId: String? = "pay-1",
        eventType: String? = "PAYMENT_SUCCEEDED",
        accountNum: String? = "acct-1",
        retryCount: Int = 0
    ) = PaymentNotificationRequest(paymentId, eventType, accountNum, retryCount)

    private fun notification(
        id: UUID = UUID.randomUUID(),
        paymentId: String = "pay-1",
        accountNum: String = "acct-1",
        status: NotificationStatus = NotificationStatus.RECEIVED,
        retryCount: Int = 0,
        eventType: String = "PAYMENT_SUCCEEDED"
    ) = Notification().apply {
        this.id = id
        this.paymentId = paymentId
        this.accountNum = accountNum
        this.status = status
        this.retryCount = retryCount
        this.eventType = eventType
    }

    @Test
    fun `validation failure propagates and does not persist`() {
        val req = request(paymentId = null)
        every { notificationValidator.validate(req) } throws IllegalArgumentException("missing paymentId")

        assertThrows(IllegalArgumentException::class.java) {
            service.ingest(req)
        }

        verify(exactly = 0) { notificationRepository.saveAndFlush(any()) }
    }

    @Test
    fun `idempotent replay returns prior status with 202 for non-terminal`() {
        val prior = notification(status = NotificationStatus.QUEUED_FOR_RETRY, retryCount = 1)
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.of(prior)

        val result = service.ingest(request())

        assertEquals(202, result.httpStatus)
        assertEquals(NotificationStatus.QUEUED_FOR_RETRY, result.response.status)
        assertEquals(prior.id, result.response.notificationId)
        verify(exactly = 0) { notificationRepository.saveAndFlush(any()) }
    }

    @Test
    fun `idempotent replay returns 409 for FAILED terminal status`() {
        val prior = notification(status = NotificationStatus.FAILED)
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.of(prior)

        val result = service.ingest(request())

        assertEquals(409, result.httpStatus)
        assertEquals(NotificationStatus.FAILED, result.response.status)
    }

    @Test
    fun `idempotent replay returns 409 for DEACTIVATED terminal status`() {
        val prior = notification(status = NotificationStatus.DEACTIVATED)
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.of(prior)

        val result = service.ingest(request())

        assertEquals(409, result.httpStatus)
        assertEquals(NotificationStatus.DEACTIVATED, result.response.status)
    }

    @Test
    fun `new notification with retryCount below max is queued for retry`() {
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.empty()
        val saved = notification(retryCount = 1)
        every { notificationRepository.saveAndFlush(any()) } returns saved
        every { notificationRepository.save(any()) } answers { firstArg() }
        every { retryQueuePublisher.computeBackoffSeconds(2) } returns 2L

        val result = service.ingest(request(retryCount = 1))

        assertEquals(202, result.httpStatus)
        assertEquals(NotificationStatus.QUEUED_FOR_RETRY, result.response.status)

        val msgSlot = slot<RetryMessage>()
        verify { retryQueuePublisher.publish(capture(msgSlot)) }
        assertEquals(2, msgSlot.captured.attempt)
        assertEquals(2L, msgSlot.captured.backoffSeconds)
        assertEquals(saved.id, msgSlot.captured.notificationId)
        verify { notificationRepository.save(any()) }
    }

    @Test
    fun `new notification with retryCount at max deactivates and fails`() {
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.empty()
        val saved = notification(retryCount = 3)
        every { notificationRepository.saveAndFlush(any()) } returns saved
        val failed = notification(id = saved.id, status = NotificationStatus.DEACTIVATED, retryCount = 3)
        every { deactivationService.deactivateAndFail(saved) } returns failed

        val result = service.ingest(request(retryCount = 3))

        assertEquals(409, result.httpStatus)
        assertEquals(NotificationStatus.DEACTIVATED, result.response.status)
        verify { deactivationService.deactivateAndFail(saved) }
        verify(exactly = 0) { retryQueuePublisher.publish(any()) }
    }

    @Test
    fun `unique violation on insert treated as idempotent replay when prior found`() {
        every { notificationRepository.findByPaymentId("pay-1") } returnsMany listOf(
            Optional.empty(),
            Optional.of(notification(status = NotificationStatus.QUEUED_FOR_RETRY))
        )
        every { notificationRepository.saveAndFlush(any()) } throws DataIntegrityViolationException("dup")

        val result = service.ingest(request())

        assertEquals(202, result.httpStatus)
        assertEquals(NotificationStatus.QUEUED_FOR_RETRY, result.response.status)
        verify(exactly = 2) { notificationRepository.findByPaymentId("pay-1") }
    }

    @Test
    fun `unique violation with no re-read returns 202 accepted`() {
        every { notificationRepository.findByPaymentId("pay-1") } returnsMany listOf(
            Optional.empty(),
            Optional.empty()
        )
        every { notificationRepository.saveAndFlush(any()) } throws DataIntegrityViolationException("dup")

        val result = service.ingest(request())

        assertEquals(202, result.httpStatus)
        assertEquals(NotificationStatus.RECEIVED, result.response.status)
        assertEquals(null, result.response.notificationId)
    }

    @Test
    fun `eventType defaults to UNKNOWN when null`() {
        every { notificationRepository.findByPaymentId("pay-1") } returns Optional.empty()
        val savedSlot = slot<Notification>()
        every { notificationRepository.saveAndFlush(capture(savedSlot)) } answers { savedSlot.captured }
        every { notificationRepository.save(any()) } answers { firstArg() }
        every { retryQueuePublisher.computeBackoffSeconds(1) } returns 1L

        service.ingest(request(eventType = null, retryCount = 0))

        assertEquals("UNKNOWN", savedSlot.captured.eventType)
    }
}
