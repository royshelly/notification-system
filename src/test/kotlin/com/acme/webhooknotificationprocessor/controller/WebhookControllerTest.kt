package com.acme.webhooknotificationprocessor.controller

import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import com.acme.webhooknotificationprocessor.dto.IngestResult
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationResponse
import com.acme.webhooknotificationprocessor.service.ApiKeyAuthenticator
import com.acme.webhooknotificationprocessor.service.NotificationValidator
import com.acme.webhooknotificationprocessor.service.WebhookIngestService
import com.fasterxml.jackson.databind.ObjectMapper
import com.ninjasquad.springmockk.MockkBean
import io.mockk.every
import io.mockk.just
import io.mockk.Runs
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.post
import java.util.UUID

@WebMvcTest(WebhookController::class)
class WebhookControllerTest {

    @Autowired
    lateinit var mockMvc: MockMvc

    @Autowired
    lateinit var objectMapper: ObjectMapper

    @MockkBean
    lateinit var apiKeyAuthenticator: ApiKeyAuthenticator

    @MockkBean
    lateinit var webhookIngestService: WebhookIngestService

    @MockkBean
    lateinit var notificationValidator: NotificationValidator

    private fun requestJson(
        paymentId: String? = "pay-123",
        eventType: String? = "PAYMENT_SUCCEEDED",
        accountNum: String? = "acct-1",
        retryCount: Int = 0
    ): String {
        val map = mutableMapOf<String, Any?>(
            "paymentId" to paymentId,
            "eventType" to eventType,
            "accountNum" to accountNum,
            "retryCount" to retryCount
        )
        return objectMapper.writeValueAsString(map)
    }

    @Test
    fun `happy path returns 202 and body when retryCount below max`() {
        val notificationId = UUID.randomUUID()
        val response = PaymentNotificationResponse(
            notificationId = notificationId,
            paymentId = "pay-123",
            status = NotificationStatus.QUEUED_FOR_RETRY,
            retryCount = 1,
            message = "queued for retry"
        )

        every { apiKeyAuthenticator.requireValidApiKey(any()) } just Runs
        every { notificationValidator.validate(any()) } just Runs
        every { webhookIngestService.ingest(any()) } returns IngestResult(response, 202)

        mockMvc.post("/webhooks/payments") {
            contentType = MediaType.APPLICATION_JSON
            header("X-Api-Key", "valid-key")
            content = requestJson(retryCount = 1)
        }.andExpect {
            status { isAccepted() }
            jsonPath("$.notificationId") { value(notificationId.toString()) }
            jsonPath("$.paymentId") { value("pay-123") }
            jsonPath("$.status") { value("QUEUED_FOR_RETRY") }
            jsonPath("$.retryCount") { value(1) }
            jsonPath("$.message") { value("queued for retry") }
        }
    }

    @Test
    fun `retry count at or above max returns 409`() {
        val notificationId = UUID.randomUUID()
        val response = PaymentNotificationResponse(
            notificationId = notificationId,
            paymentId = "pay-999",
            status = NotificationStatus.DEACTIVATED,
            retryCount = 3,
            message = "account deactivated"
        )

        every { apiKeyAuthenticator.requireValidApiKey(any()) } just Runs
        every { notificationValidator.validate(any()) } just Runs
        every { webhookIngestService.ingest(any()) } returns IngestResult(response, 409)

        mockMvc.post("/webhooks/payments") {
            contentType = MediaType.APPLICATION_JSON
            header("X-Api-Key", "valid-key")
            content = requestJson(paymentId = "pay-999", retryCount = 3)
        }.andExpect {
            status { isConflict() }
            jsonPath("$.status") { value("DEACTIVATED") }
            jsonPath("$.retryCount") { value(3) }
        }
    }

    @Test
    fun `duplicate payment id returns existing notification idempotently`() {
        val notificationId = UUID.randomUUID()
        val response = PaymentNotificationResponse(
            notificationId = notificationId,
            paymentId = "pay-dup",
            status = NotificationStatus.RECEIVED,
            retryCount = 0,
            message = "idempotent replay"
        )

        every { apiKeyAuthenticator.requireValidApiKey(any()) } just Runs
        every { notificationValidator.validate(any()) } just Runs
        every { webhookIngestService.ingest(any()) } returns IngestResult(response, 200)

        mockMvc.post("/webhooks/payments") {
            contentType = MediaType.APPLICATION_JSON
            header("X-Api-Key", "valid-key")
            content = requestJson(paymentId = "pay-dup")
        }.andExpect {
            status { isOk() }
            jsonPath("$.message") { value("idempotent replay") }
        }
    }

    @Test
    fun `invalid api key throws and does not ingest`() {
        every {
            apiKeyAuthenticator.requireValidApiKey(any())
        } throws RuntimeException("invalid api key")

        mockMvc.post("/webhooks/payments") {
            contentType = MediaType.APPLICATION_JSON
            header("X-Api-Key", "bad-key")
            content = requestJson()
        }.andExpect {
            status { is5xxServerError() }
        }
    }

    @Test
    fun `missing payment id fails validation`() {
        every { apiKeyAuthenticator.requireValidApiKey(any()) } just Runs
        every {
            notificationValidator.validate(any())
        } throws IllegalArgumentException("payment_id is required")

        mockMvc.post("/webhooks/payments") {
            contentType = MediaType.APPLICATION_JSON
            header("X-Api-Key", "valid-key")
            content = requestJson(paymentId = null)
        }.andExpect {
            status { is5xxServerError() }
        }
    }
}
