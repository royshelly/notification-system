package com.acme.webhooknotificationprocessor.controller

import com.acme.webhooknotificationprocessor.dto.ErrorResponse
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import com.acme.webhooknotificationprocessor.dto.PaymentNotificationResponse
import com.acme.webhooknotificationprocessor.service.ApiKeyAuthenticator
import com.acme.webhooknotificationprocessor.service.NotificationValidator
import com.acme.webhooknotificationprocessor.service.WebhookIngestService
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/webhooks")
class WebhookController(
    private val apiKeyAuthenticator: ApiKeyAuthenticator,
    private val webhookIngestService: WebhookIngestService,
    private val notificationValidator: NotificationValidator
) {

    private val log = LoggerFactory.getLogger(WebhookController::class.java)

    @PostMapping("/payments")
    fun receivePaymentNotification(
        @RequestHeader(value = "X-Api-Key", required = false) apiKey: String?,
        @RequestBody request: PaymentNotificationRequest
    ): ResponseEntity<PaymentNotificationResponse> {
        log.info(
            "Received payment notification: paymentId={}, eventType={}, retryCount={}",
            request.paymentId, request.eventType, request.retryCount
        )

        // Authenticate: throws on invalid key (mapped to 401 by exception handler)
        apiKeyAuthenticator.requireValidApiKey(apiKey)

        // Validate: throws on missing payment_id / invalid input (mapped to 400)
        notificationValidator.validate(request)

        // Delegate to ingest service which decides business outcome + http status
        val result = webhookIngestService.ingest(request)

        log.info(
            "Processed payment notification: paymentId={}, status={}, httpStatus={}",
            request.paymentId, result.response.status, result.httpStatus
        )

        return ResponseEntity
            .status(HttpStatus.valueOf(result.httpStatus))
            .body(result.response)
    }
}
