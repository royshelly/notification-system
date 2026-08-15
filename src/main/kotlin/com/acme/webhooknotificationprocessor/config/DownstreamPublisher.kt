package com.acme.webhooknotificationprocessor.config

import com.acme.webhooknotificationprocessor.dto.DownstreamResultMessage
import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.retry.support.RetryTemplate
import org.springframework.stereotype.Component
import software.amazon.awssdk.services.sns.SnsClient
import software.amazon.awssdk.services.sns.model.MessageAttributeValue
import software.amazon.awssdk.services.sns.model.PublishRequest

@Component
class DownstreamPublisher(
    private val snsClient: SnsClient,
    private val objectMapper: ObjectMapper,
    private val downstreamRetryTemplate: RetryTemplate,
    @Value("\${downstream.topic-arn:}") private val topicArn: String
) {

    private val log = LoggerFactory.getLogger(DownstreamPublisher::class.java)

    fun publishResult(message: DownstreamResultMessage) {
        require(topicArn.isNotBlank()) { "Downstream topic ARN must be configured" }

        val payload = try {
            objectMapper.writeValueAsString(message)
        } catch (ex: Exception) {
            log.error(
                "Failed to serialize downstream result message for notificationId={}",
                message.notificationId, ex
            )
            throw ex
        }

        try {
            downstreamRetryTemplate.execute<Unit, Exception> { context ->
                val attempt = context.retryCount + 1
                log.debug(
                    "Publishing downstream result notificationId={} paymentId={} status={} attempt={}",
                    message.notificationId, message.paymentId, message.status, attempt
                )

                val request = PublishRequest.builder()
                    .topicArn(topicArn)
                    .message(payload)
                    .messageAttributes(
                        mapOf(
                            "notificationId" to MessageAttributeValue.builder()
                                .dataType("String")
                                .stringValue(message.notificationId.toString())
                                .build(),
                            "paymentId" to MessageAttributeValue.builder()
                                .dataType("String")
                                .stringValue(message.paymentId)
                                .build(),
                            "status" to MessageAttributeValue.builder()
                                .dataType("String")
                                .stringValue(message.status.name)
                                .build()
                        )
                    )
                    .build()

                val response = snsClient.publish(request)
                log.info(
                    "Published downstream result notificationId={} paymentId={} status={} sns_messageId={}",
                    message.notificationId, message.paymentId, message.status, response.messageId()
                )
            }
        } catch (ex: Exception) {
            log.error(
                "Exhausted downstream publish retries for notificationId={} paymentId={} status={}",
                message.notificationId, message.paymentId, message.status, ex
            )
            throw ex
        }
    }
}
