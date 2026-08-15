package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.dto.PaymentNotificationRequest
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException

/**
 * Validation component enforcing required-field business rules for
 * incoming payment webhook notifications.
 *
 * Responsibilities:
 *  - Validate required fields: payment_id, event_type, account_num
 *  - Reject notification_without_payment_id with HTTP 400
 *  - Ensure retry_count defaults to 0 if absent / negative
 *
 * Validation failures throw a 400 (BAD_REQUEST) and are rejected
 * synchronously without persistence or DLQ routing.
 */
@Service
class NotificationValidator {

    private val logger = LoggerFactory.getLogger(NotificationValidator::class.java)

    /**
     * Validates the incoming payment notification request.
     *
     * Throws [ResponseStatusException] with HTTP 400 when any required
     * field is missing or blank. Does not persist anything.
     */
    fun validate(request: PaymentNotificationRequest) {
        val errors = mutableListOf<String>()

        if (request.paymentId.isNullOrBlank()) {
            errors.add("payment_id is required")
        }
        if (request.eventType.isNullOrBlank()) {
            errors.add("event_type is required")
        }
        if (request.accountNum.isNullOrBlank()) {
            errors.add("account_num is required")
        }

        // retry_count defaults to 0 in the DTO; guard against negative values.
        if (request.retryCount < 0) {
            errors.add("retry_count must be >= 0")
        }

        if (errors.isNotEmpty()) {
            val message = errors.joinToString("; ")
            logger.warn(
                "Rejecting payment notification (paymentId={}): validation failed: {}",
                request.paymentId,
                message
            )
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, message)
        }

        logger.debug(
            "Validation passed for payment notification (paymentId={}, eventType={}, retryCount={})",
            request.paymentId,
            request.eventType,
            request.retryCount
        )
    }
}
