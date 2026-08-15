package com.acme.webhooknotificationprocessor.listener

import com.acme.webhooknotificationprocessor.config.DownstreamPublisher
import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.Notification
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.DownstreamResultMessage
import com.acme.webhooknotificationprocessor.dto.RetryMessage
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import com.acme.webhooknotificationprocessor.service.DeactivationService
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.Optional
import java.util.UUID

class RetryWorkerTest {

    private lateinit var notificationRepository: NotificationRepository
    private lateinit var deactivationService: DeactivationService
    private lateinit var downstreamPublisher: DownstreamPublisher
    private lateinit var retryQueuePublisher: RetryQueuePublisher
    private lateinit var worker: RetryWorker

    @BeforeEach
    fun setUp() {
        notificationRepository = mockk(relaxed = true)
        deactivationService = mockk(relaxed = true)
        downstreamPublisher = mockk(relaxed = true)
        retryQueuePublisher = mockk(relaxed = true)
        worker = RetryWorker(
            notificationRepository,
            deactivationService,
            downstreamPublisher,
            retryQueuePublisher
        )
    }

    private fun buildNotification(
        id: UUID = UUID.randomUUID(),
        status: NotificationStatus = NotificationStatus.RECEIVED,
        retryCount: Int = 0,
        paymentId: String = "pay-123",
        accountNum: String = "acct-999"
    ): Notification {
        val n = Notification()
        n.id = id
        n.paymentId = paymentId
        n.eventType = "payment.captured"
        n.status = status
        n.accountNum = accountNum
        n.retryCount = retryCount
        return n
    }

    private fun buildMessage(
        notificationId: UUID,
        paymentId: String = "pay-123",
        accountNum: String = "acct-999",
        attempt: Int = 1,
        backoffSeconds: Long = 1
    ): RetryMessage = RetryMessage(
        notificationId = notificationId,
        paymentId = paymentId,
        accountNum = accountNum,
        attempt = attempt,
        backoffSeconds = backoffSeconds
    )

    @Test
    fun `notification not found routes message to DLQ`() {
        val id = UUID.randomUUID()
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.empty()

        worker.onMessage(message)

        verify(exactly = 1) { retryQueuePublisher.sendToDlq(message, "notification_not_found") }
        verify(exactly = 0) { notificationRepository.save(any()) }
        verify(exactly = 0) { downstreamPublisher.publishResult(any()) }
    }

    @Test
    fun `terminal state SUCCEEDED is idempotent no-op`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.SUCCEEDED)
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.of(notification)

        worker.onMessage(message)

        verify(exactly = 0) { notificationRepository.save(any()) }
        verify(exactly = 0) { downstreamPublisher.publishResult(any()) }
        verify(exactly = 0) { retryQueuePublisher.sendToDlq(any(), any()) }
    }

    @Test
    fun `terminal state FAILED is idempotent no-op`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.FAILED)
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.of(notification)

        worker.onMessage(message)

        verify(exactly = 0) { notificationRepository.save(any()) }
        verify(exactly = 0) { downstreamPublisher.publishResult(any()) }
    }

    @Test
    fun `terminal state DEACTIVATED is idempotent no-op`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.DEACTIVATED)
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.of(notification)

        worker.onMessage(message)

        verify(exactly = 0) { notificationRepository.save(any()) }
        verify(exactly = 0) { downstreamPublisher.publishResult(any()) }
    }

    @Test
    fun `unexpected status PROCESSING is skipped`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.PROCESSING)
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.of(notification)

        worker.onMessage(message)

        verify(exactly = 0) { notificationRepository.save(any()) }
        verify(exactly = 0) { downstreamPublisher.publishResult(any()) }
        verify(exactly = 0) { retryQueuePublisher.sendToDlq(any(), any()) }
    }

    @Test
    fun `successful processing transitions to PROCESSING then SUCCEEDED and publishes downstream`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.RECEIVED, retryCount = 0)
        val message = buildMessage(id)
        every { notificationRepository.findById(id) } returns Optional.of(notification)
        every { notificationRepository.save(any()) } answers { firstArg() }

        val resultSlot = slot<DownstreamResultMessage>()
        every { downstreamPublisher.publishResult(capture(resultSlot)) } returns Unit

        worker.onMessage(message)

        // Save called at least twice: transitionToProcessing + SUCCEEDED
        verify(atLeast = 2) { notificationRepository.save(notification) }
        verify(exactly = 1) { downstreamPublisher.publishResult(any()) }
        assertEquals(NotificationStatus.SUCCEEDED, notification.status)
        assertEquals(id, resultSlot.captured.notificationId)
        assertEquals(NotificationStatus.SUCCEEDED, resultSlot.captured.status)
        verify(exactly = 0) { retryQueuePublisher.sendToDlq(any(), any()) }
        verify(exactly = 0) { deactivationService.deactivateAndFail(any()) }
    }

    @Test
    fun `max retries exceeded deactivates and fails without re-enqueue`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.QUEUED_FOR_RETRY, retryCount = 3)
        val message = buildMessage(id, attempt = 3)
        every { notificationRepository.findById(id) } returns Optional.of(notification)
        every { notificationRepository.save(any()) } answers { firstArg() }

        val deactivated = buildNotification(id = id, status = NotificationStatus.DEACTIVATED, retryCount = 3)
        every { deactivationService.deactivateAndFail(notification) } returns deactivated

        val resultSlot = slot<DownstreamResultMessage>()
        every { downstreamPublisher.publishResult(capture(resultSlot)) } returns Unit

        worker.onMessage(message)

        verify(exactly = 1) { deactivationService.deactivateAndFail(notification) }
        verify(exactly = 1) { downstreamPublisher.publishResult(any()) }
        assertEquals(NotificationStatus.DEACTIVATED, resultSlot.captured.status)
        verify(exactly = 0) { retryQueuePublisher.publish(any()) }
    }

    @Test
    fun `transient failure below max retries re-enqueues with backoff`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.RECEIVED, retryCount = 0)
        val message = buildMessage(id, attempt = 1)
        every { notificationRepository.findById(id) } returns Optional.of(notification)
        every { notificationRepository.save(any()) } answers { firstArg() }

        // First publish (success attempt) throws transient error
        every { downstreamPublisher.publishResult(any()) } throws RuntimeException("downstream timeout")
        every { retryQueuePublisher.computeBackoffSeconds(1) } returns 2L

        val enqueueSlot = slot<RetryMessage>()
        every { retryQueuePublisher.publish(capture(enqueueSlot)) } returns Unit

        worker.onMessage(message)

        assertEquals(1, notification.retryCount)
        assertEquals(NotificationStatus.QUEUED_FOR_RETRY, notification.status)
        verify(exactly = 1) { retryQueuePublisher.computeBackoffSeconds(1) }
        verify(exactly = 1) { retryQueuePublisher.publish(any()) }
        assertEquals(id, enqueueSlot.captured.notificationId)
        assertEquals(1, enqueueSlot.captured.attempt)
        assertEquals(2L, enqueueSlot.captured.backoffSeconds)
        verify(exactly = 0) { retryQueuePublisher.sendToDlq(any(), any()) }
    }

    @Test
    fun `transient failure exhausting retries deactivates and routes to DLQ`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.QUEUED_FOR_RETRY, retryCount = 2)
        val message = buildMessage(id, attempt = 3)
        every { notificationRepository.findById(id) } returns Optional.of(notification)
        every { notificationRepository.save(any()) } answers { firstArg() }

        every { downstreamPublisher.publishResult(any()) } throws RuntimeException("permanent downstream error")

        val deactivated = buildNotification(id = id, status = NotificationStatus.DEACTIVATED, retryCount = 3)
        every { deactivationService.deactivateAndFail(notification) } returns deactivated

        worker.onMessage(message)

        assertEquals(3, notification.retryCount)
        verify(exactly = 1) { deactivationService.deactivateAndFail(notification) }
        val reasonSlot = slot<String>()
        verify(exactly = 1) { retryQueuePublisher.sendToDlq(message, capture(reasonSlot)) }
        assertEquals(true, reasonSlot.captured.startsWith("retries_exhausted:"))
        verify(exactly = 0) { retryQueuePublisher.publish(any()) }
    }

    @Test
    fun `QUEUED_FOR_RETRY status is eligible for processing`() {
        val id = UUID.randomUUID()
        val notification = buildNotification(id = id, status = NotificationStatus.QUEUED_FOR_RETRY, retryCount = 1)
        val message = buildMessage(id, attempt = 2)
        every { notificationRepository.findById(id) } returns Optional.of(notification)
        every { notificationRepository.save(any()) } answers { firstArg() }
        every { downstreamPublisher.publishResult(any()) } returns Unit

        worker.onMessage(message)

        assertEquals(NotificationStatus.SUCCEEDED, notification.status)
        verify(exactly = 1) { downstreamPublisher.publishResult(any()) }
    }
}
