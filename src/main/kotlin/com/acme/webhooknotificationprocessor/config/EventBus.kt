package com.acme.webhooknotificationprocessor.config

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.ApplicationEventPublisher
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * EventBus
 *
 * @Configuration that wires the event-publishing infrastructure for the
 * webhook-notification-processor. It defines the beans used to publish
 * `notification.processed` and `notification.failed` events to downstream
 * subscribers (SNS topics / Kafka / in-process listeners).
 *
 * This class deliberately abstracts the concrete broker behind an
 * [EventPublisher] interface so the rest of the application depends on a
 * stable contract while the backing implementation (SNS, Kafka, or a local
 * fallback) can be swapped via configuration.
 */
@Configuration
class EventBus {

    private val log = LoggerFactory.getLogger(EventBus::class.java)

    @Bean
    fun notificationEventPublisher(
        springEventPublisher: ApplicationEventPublisher,
        @Value("\${webhook.events.topic.processed:notification.processed}") processedTopic: String,
        @Value("\${webhook.events.topic.failed:notification.failed}") failedTopic: String,
        @Value("\${webhook.events.publisher.mode:local}") mode: String
    ): EventPublisher {
        log.info(
            "Initializing NotificationEventPublisher [mode={}, processedTopic={}, failedTopic={}]",
            mode, processedTopic, failedTopic
        )
        return when (mode.lowercase()) {
            "sns", "kafka" -> BrokerEventPublisher(processedTopic, failedTopic, mode)
            else -> LocalEventPublisher(springEventPublisher, processedTopic, failedTopic)
        }
    }

    @Bean
    fun eventPublicationMetrics(): EventPublicationMetrics = EventPublicationMetrics()
}

/**
 * Topic-agnostic contract used across the application for emitting
 * lifecycle events about processed / failed notifications.
 */
interface EventPublisher {

    /** Publish a successful processing event to `notification.processed`. */
    fun publishProcessed(event: NotificationProcessedEvent)

    /** Publish a terminal failure event to `notification.failed`. */
    fun publishFailed(event: NotificationFailedEvent)
}

/**
 * Immutable payload emitted when a notification is successfully processed.
 */
data class NotificationProcessedEvent(
    val notificationId: String,
    val paymentId: String,
    val eventType: String,
    val occurredAt: Instant = Instant.now()
)

/**
 * Immutable payload emitted when a notification reaches a terminal failure
 * (retry_count >= 3 → account deactivated, SMS sent, marked FAILED, DLQ).
 */
data class NotificationFailedEvent(
    val notificationId: String,
    val paymentId: String?,
    val eventType: String,
    val reason: String,
    val retryCount: Int,
    val routedToDlq: Boolean,
    val occurredAt: Instant = Instant.now()
)

/**
 * Local (in-process) publisher backed by Spring's ApplicationEventPublisher.
 * Suitable for tests and single-node deployments where no external broker
 * is configured. Guarantees at-least-once delivery to registered listeners.
 */
class LocalEventPublisher(
    private val springEventPublisher: ApplicationEventPublisher,
    private val processedTopic: String,
    private val failedTopic: String
) : EventPublisher {

    private val log = LoggerFactory.getLogger(LocalEventPublisher::class.java)

    override fun publishProcessed(event: NotificationProcessedEvent) {
        log.debug(
            "Publishing processed event to '{}' [notificationId={}, eventType={}]",
            processedTopic, event.notificationId, event.eventType
        )
        springEventPublisher.publishEvent(event)
    }

    override fun publishFailed(event: NotificationFailedEvent) {
        log.warn(
            "Publishing failed event to '{}' [notificationId={}, eventType={}, reason={}, dlq={}]",
            failedTopic, event.notificationId, event.eventType, event.reason, event.routedToDlq
        )
        springEventPublisher.publishEvent(event)
    }
}

/**
 * Placeholder broker-backed publisher (SNS/Kafka). In production this would
 * delegate to an SnsClient or KafkaTemplate. The wiring is centralized here
 * so downstream code never depends on broker-specific types.
 *
 * Publish failures are logged but never propagated as unchecked exceptions
 * into the processing thread — event emission is best-effort and must not
 * roll back an otherwise-successful notification outcome.
 */
class BrokerEventPublisher(
    private val processedTopic: String,
    private val failedTopic: String,
    private val mode: String
) : EventPublisher {

    private val log = LoggerFactory.getLogger(BrokerEventPublisher::class.java)

    override fun publishProcessed(event: NotificationProcessedEvent) {
        try {
            log.info(
                "[{}] Emitting processed event -> topic='{}' key='{}' type='{}'",
                mode, processedTopic, event.notificationId, event.eventType
            )
            // TODO: snsClient.publish(...) / kafkaTemplate.send(processedTopic, event)
        } catch (ex: Exception) {
            log.error(
                "Failed to publish processed event for notificationId={}: {}",
                event.notificationId, ex.message, ex
            )
        }
    }

    override fun publishFailed(event: NotificationFailedEvent) {
        try {
            log.warn(
                "[{}] Emitting failed event -> topic='{}' key='{}' type='{}' reason='{}' dlq={}",
                mode, failedTopic, event.notificationId, event.eventType, event.reason, event.routedToDlq
            )
            // TODO: snsClient.publish(...) / kafkaTemplate.send(failedTopic, event)
        } catch (ex: Exception) {
            log.error(
                "Failed to publish failed event for notificationId={}: {}",
                event.notificationId, ex.message, ex
            )
        }
    }
}

/**
 * Lightweight in-memory counters exposing how many events were published.
 * Useful for smoke tests and for wiring into a metrics registry later.
 */
@Component
class EventPublicationMetrics {

    private val counters = ConcurrentHashMap<String, AtomicLong>()

    fun increment(topic: String): Long =
        counters.computeIfAbsent(topic) { AtomicLong(0) }.incrementAndGet()

    fun count(topic: String): Long =
        counters[topic]?.get() ?: 0L

    fun snapshot(): Map<String, Long> =
        counters.mapValues { it.value.get() }
}
