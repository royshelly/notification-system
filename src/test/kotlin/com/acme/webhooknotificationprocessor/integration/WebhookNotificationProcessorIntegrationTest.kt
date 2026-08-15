package com.acme.webhooknotificationprocessor.integration

import com.acme.webhooknotificationprocessor.config.DownstreamPublisher
import com.acme.webhooknotificationprocessor.config.RetryQueuePublisher
import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import com.acme.webhooknotificationprocessor.repository.AccountRepository
import com.acme.webhooknotificationprocessor.repository.AuditLogRepository
import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import com.fasterxml.jackson.databind.ObjectMapper
import com.ninjasquad.springmockk.MockkBean
import io.mockk.every
import io.mockk.justRun
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.http.MediaType
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.post
import java.util.UUID

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
class WebhookNotificationProcessorIntegrationTest {

    @Autowired
    private lateinit var mockMvc: MockMvc

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Autowired
    private lateinit var notificationRepository: NotificationRepository

    @Autowired
    private lateinit var accountRepository: AccountRepository

    @Autowired
    private lateinit var auditLogRepository: AuditLogRepository

    @MockkBean
    private lateinit var retryQueuePublisher: RetryQueuePublisher

    @MockkBean
    private lateinit var downstreamPublisher: DownstreamPublisher

    private val validApiKey = "test-api-key"

    @BeforeEach
    fun setUp() {
        auditLogRepository.deleteAll()
        notificationRepository.deleteAll()
        accountRepository.deleteAll()

        justRun { retryQueuePublisher.publish(any()) }
        justRun { retryQueuePublisher.sendToDlq(any(), any()) }
        every { retryQueuePublisher.computeBackoffSeconds(any()) } answers {
            val attempt = firstArg<Int>()
            when (attempt) {
                0 -> 1L
                1 -> 2L
                2 -> 4L
                else -> 8L
            }
        }
        justRun { downstreamPublisher.publishResult(any()) }
    }

    @Test
    fun `happy path - retry_count below threshold persists and queues for retry`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-happy-001",
            eventType = "payment.succeeded",
            accountNum = "acct-001",
            retryCount = 0
        )

        val result = mockMvc.post("/webhooks/payments") {
            header("X-Api-Key", validApiKey)
            contentType = MediaType.APPLICATION_JSON
            content = objectMapper.writeValueAsString(request)
        }.andReturn()

        val status = result.response.status
        assert(status == 202) { "Expected 202 but got $status" }

        val persisted = notificationRepository.findByPaymentId("pay-happy-001")
        assert(persisted.isPresent) { "Notification should have been persisted" }
        val notification = persisted.get()
        assert(notification.status == NotificationStatus.QUEUED_FOR_RETRY) {
            "Expected QUEUED_FOR_RETRY but got ${notification.status}"
        }
    }

    @Test
    fun `business rule - missing payment id returns 400 and does not persist`() {
        val request = PaymentNotificationRequest(
            paymentId = null,
            eventType = "payment.succeeded",
            accountNum = "acct-002",
            retryCount = 0
        )

        val result = mockMvc.post("/webhooks/payments") {
            header("X-Api-Key", validApiKey)
            contentType = MediaType.APPLICATION_JSON
            content = objectMapper.writeValueAsString(request)
        }.andReturn()

        val status = result.response.status
        assert(status == 400) { "Expected 400 but got $status" }

        assert(notificationRepository.findAll().isEmpty()) {
            "No notification should have been persisted for validation failure"
        }
    }

    @Test
    fun `business rule - invalid api key returns 401`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-auth-001",
            eventType = "payment.succeeded",
            accountNum = "acct-003",
            retryCount = 0
        )

        val result = mockMvc.post("/webhooks/payments") {
            header("X-Api-Key", "wrong-key")
            contentType = MediaType.APPLICATION_JSON
            content = objectMapper.writeValueAsString(request)
        }.andReturn()

        val status = result.response.status
        assert(status == 401) { "Expected 401 but got $status" }

        assert(notificationRepository.findByPaymentId("pay-auth-001").isEmpty) {
            "No notification should have been persisted for auth failure"
        }
    }

    @Test
    fun `business rule - retry_count at or above threshold deactivates and fails`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-exhausted-001",
            eventType = "payment.failed",
            accountNum = "acct-004",
            retryCount = 3
        )

        val result = mockMvc.post("/webhooks/payments") {
            header("X-Api-Key", validApiKey)
            contentType = MediaType.APPLICATION_JSON
            content = objectMapper.writeValueAsString(request)
        }.andReturn()

        val status = result.response.status
        assert(status == 409) { "Expected 409 but got $status" }

        val persisted = notificationRepository.findByPaymentId("pay-exhausted-001")
        assert(persisted.isPresent) { "Notification should have been persisted" }
        val terminalStates = setOf(NotificationStatus.FAILED, NotificationStatus.DEACTIVATED)
        assert(persisted.get().status in terminalStates) {
            "Expected terminal state but got ${persisted.get().status}"
        }

        val notificationId: UUID = persisted.get().id
        val auditEntries = auditLogRepository.findByNotificationId(notificationId)
        assert(auditEntries.isNotEmpty()) {
            "Expected an audit log entry for the deactivation flow"
        }
    }
}
