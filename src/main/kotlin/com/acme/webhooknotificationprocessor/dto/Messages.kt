package com.acme.webhooknotificationprocessor.dto

import com.acme.webhooknotificationprocessor.domain.NotificationStatus
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotNull
import jakarta.validation.constraints.PositiveOrZero
import java.util.UUID

data class PaymentNotificationRequest(
    @field:NotBlank
    val paymentId: String?,

    @field:NotBlank
    val eventType: String?,

    @field:NotBlank
    val accountNum: String?,

    @field:NotNull
    @field:PositiveOrZero
    val retryCount: Int = 0
)

data class PaymentNotificationResponse(
    val notificationId: UUID?,
    val paymentId: String?,
    val status: NotificationStatus,
    val retryCount: Int,
    val message: String
)

data class ErrorResponse(
    val status: Int,
    val error: String,
    val message: String
)

data class RetryMessage(
    val notificationId: UUID,
    val paymentId: String,
    val accountNum: String,
    val attempt: Int,
    val backoffSeconds: Long
)

data class DownstreamResultMessage(
    val notificationId: UUID,
    val paymentId: String,
    val accountNum: String,
    val status: NotificationStatus
)

data class IngestResult(
    val response: PaymentNotificationResponse,
    val httpStatus: Int
)
