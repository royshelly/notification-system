package com.acme.webhooknotificationprocessor.config

import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.retry.backoff.ExponentialBackOffPolicy
import org.springframework.retry.policy.SimpleRetryPolicy
import org.springframework.retry.support.RetryTemplate
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sns.SnsClient
import software.amazon.awssdk.services.sqs.SqsClient

@Configuration
class AwsClientConfig {

    private val log = LoggerFactory.getLogger(AwsClientConfig::class.java)

    @Bean
    @ConditionalOnMissingBean(SqsClient::class)
    fun sqsClient(
        @Value("\${app.aws.region:us-east-1}") region: String
    ): SqsClient {
        log.info("Initializing SQS client for region={}", region)
        return SqsClient.builder()
            .region(Region.of(region))
            .credentialsProvider(DefaultCredentialsProvider.create())
            .build()
    }

    @Bean
    @ConditionalOnMissingBean(SnsClient::class)
    fun snsClient(
        @Value("\${app.aws.region:us-east-1}") region: String
    ): SnsClient {
        log.info("Initializing SNS client for region={}", region)
        return SnsClient.builder()
            .region(Region.of(region))
            .credentialsProvider(DefaultCredentialsProvider.create())
            .build()
    }

    @Bean
    @ConditionalOnMissingBean(name = ["downstreamRetryTemplate"])
    fun downstreamRetryTemplate(): RetryTemplate {
        val retryTemplate = RetryTemplate()
        val backOffPolicy = ExponentialBackOffPolicy().apply {
            initialInterval = 1000L
            multiplier = 2.0
            maxInterval = 8000L
        }
        retryTemplate.setBackOffPolicy(backOffPolicy)
        retryTemplate.setRetryPolicy(SimpleRetryPolicy(4))
        return retryTemplate
    }

    @Bean
    @ConditionalOnMissingBean(ObjectMapper::class)
    fun objectMapper(): ObjectMapper = ObjectMapper().findAndRegisterModules()
}
