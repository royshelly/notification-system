package com.acme.webhooknotificationprocessor.config

import com.acme.webhooknotificationprocessor.dto.RetryMessage
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import software.amazon.awssdk.services.sqs.SqsClient
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue
import software.amazon.awssdk.services.sqs.model.SendMessageRequest

@Component
class RetryQueuePublisher(
    private val sqsClient: SqsClient,
    @Value("\${app.sqs.retry-queue-url:http://localhost/retry-queue}")
    private val retryQueueUrl: String,
    @Value("\${app.sqs.dlq-url:http://localhost/dlq}")
    private val dlqUrl: String,
    @Value("\${app.retry.max-retries:3}")
    private val maxRetries: Int
) {

    companion object {
        private val log = LoggerFactory.getLogger(RetryQueuePublisher::class.java)
        private val BACKOFF_SCHEDULE_SECONDS = longArrayOf(1L, 2L, 4L, 8L)
        private const val SQS_MAX_DELAY_SECONDS = 900L
    }

    fun publish(message: RetryMessage) {
        val delaySeconds = boundedDelay(message.backoffSeconds)
        try {
            val attributes = mapOf(
                "notificationId" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(message.notificationId.toString())
                    .build(),
                "paymentId" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(message.paymentId)
                    .build(),
                "accountNum" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(message.accountNum)
                    .build(),
                "attempt" to MessageAttributeValue.builder()
                    .dataType("Number")
                    .stringValue(message.attempt.toString())
                    .build()
            )

            val requestBuilder = SendMessageRequest.builder()
                .queueUrl(retryQueueUrl)
                .messageBody(buildBody(message))
                .messageAttributes(attributes)

            if (retryQueueUrl.endsWith(".fifo")) {
                requestBuilder
                    .messageGroupId(message.paymentId)
                    .messageDeduplicationId("${message.paymentId}-${message.attempt}")
            } else {
                requestBuilder.delaySeconds(delaySeconds.toInt())
            }

            val result = sqsClient.sendMessage(requestBuilder.build())
            log.info(
                "Published retry message notificationId={} paymentId={} attempt={} delaySeconds={} sqsMessageId={}",
                message.notificationId, message.paymentId, message.attempt, delaySeconds, result.messageId()
            )
        } catch (ex: Exception) {
            log.error(
                "Failed to publish retry message notificationId={} paymentId={} attempt={}: {}",
                message.notificationId, message.paymentId, message.attempt, ex.message, ex
            )
            sendToDlq(message, "publish_failure: ${ex.message}")
        }
    }

    fun computeBackoffSeconds(attempt: Int): Long {
        if (attempt <= 0) {
            return BACKOFF_SCHEDULE_SECONDS.first()
        }
        val index = attempt - 1
        return if (index < BACKOFF_SCHEDULE_SECONDS.size) {
            BACKOFF_SCHEDULE_SECONDS[index]
        } else {
            BACKOFF_SCHEDULE_SECONDS.last()
        }
    }

    fun sendToDlq(message: RetryMessage, reason: String) {
        try {
            val attributes = mapOf(
                "notificationId" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(message.notificationId.toString())
                    .build(),
                "paymentId" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(message.paymentId)
                    .build(),
                "reason" to MessageAttributeValue.builder()
                    .dataType("String")
                    .stringValue(reason)
                    .build()
            )

            val requestBuilder = SendMessageRequest.builder()
                .queueUrl(dlqUrl)
                .messageBody(buildBody(message))
                .messageAttributes(attributes)

            if (dlqUrl.endsWith(".fifo")) {
                requestBuilder
                    .messageGroupId(message.paymentId)
                    .messageDeduplicationId("dlq-${message.paymentId}-${message.attempt}")
            }

            val result = sqsClient.sendMessage(requestBuilder.build())
            log.warn(
                "Sent message to DLQ notificationId={} paymentId={} attempt={} reason={} sqsMessageId={}",
                message.notificationId, message.paymentId, message.attempt, reason, result.messageId()
            )
        } catch (ex: Exception) {
            log.error(
                "CRITICAL: Failed to send message to DLQ notificationId={} paymentId={} reason={}: {}",
                message.notificationId, message.paymentId, reason, ex.message, ex
            )
        }
    }

    private fun boundedDelay(requested: Long): Long {
        val nonNegative = if (requested < 0L) 0L else requested
        return if (nonNegative > SQS_MAX_DELAY_SECONDS) SQS_MAX_DELAY_SECONDS else nonNegative
    }

    private fun buildBody(message: RetryMessage): String {
        return "{" +
            "\"notificationId\":\"${message.notificationId}\"," +
            "\"paymentId\":\"${message.paymentId}\"," +
            "\"accountNum\":\"${message.accountNum}\"," +
            "\"attempt\":${message.attempt}," +
            "\"backoffSeconds\":${message.backoffSeconds}" +
            "}"
    }
}
