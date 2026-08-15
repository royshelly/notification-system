package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException

class NotificationValidatorTest {

    private lateinit var validator: NotificationValidator

    @BeforeEach
    fun setUp() {
        validator = NotificationValidator()
    }

    @Test
    fun `validate passes for fully valid request`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = "acct-999",
            retryCount = 0
        )
        assertDoesNotThrow { validator.validate(request) }
    }

    @Test
    fun `validate passes with positive retry count`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = "acct-999",
            retryCount = 2
        )
        assertDoesNotThrow { validator.validate(request) }
    }

    @Test
    fun `validate rejects null payment id with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = null,
            eventType = "payment.succeeded",
            accountNum = "acct-999"
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("payment_id is required"))
    }

    @Test
    fun `validate rejects blank payment id with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "   ",
            eventType = "payment.succeeded",
            accountNum = "acct-999"
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("payment_id is required"))
    }

    @Test
    fun `validate rejects null event type with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = null,
            accountNum = "acct-999"
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("event_type is required"))
    }

    @Test
    fun `validate rejects blank event type with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "",
            accountNum = "acct-999"
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("event_type is required"))
    }

    @Test
    fun `validate rejects null account num with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = null
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("account_num is required"))
    }

    @Test
    fun `validate rejects blank account num with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = "  "
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("account_num is required"))
    }

    @Test
    fun `validate rejects negative retry count with 400`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = "acct-999",
            retryCount = -1
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        assertTrue(ex.reason!!.contains("retry_count must be >= 0"))
    }

    @Test
    fun `validate accumulates all errors in message`() {
        val request = PaymentNotificationRequest(
            paymentId = null,
            eventType = null,
            accountNum = null,
            retryCount = -5
        )
        val ex = assertThrows(ResponseStatusException::class.java) {
            validator.validate(request)
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
        val reason = ex.reason!!
        assertTrue(reason.contains("payment_id is required"))
        assertTrue(reason.contains("event_type is required"))
        assertTrue(reason.contains("account_num is required"))
        assertTrue(reason.contains("retry_count must be >= 0"))
        assertTrue(reason.contains(";"))
    }

    @Test
    fun `validate passes at retry count boundary zero`() {
        val request = PaymentNotificationRequest(
            paymentId = "pay-123",
            eventType = "payment.succeeded",
            accountNum = "acct-999",
            retryCount = 0
        )
        assertDoesNotThrow { validator.validate(request) }
    }
}
