package com.acme.webhooknotificationprocessor.config

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong

/**
 * DeadLetterQueue
 *
 * Infrastructure configuration and in-memory abstraction for the SQS Dead Letter Queue.
 *
 * Responsibility:
 *  - Capture permanently failed messages for manual remediation and alerting.
 *
 * DLQ policy:
 *  - Alarm on DLQ depth > 0.
 *  - Retain 14 days.
 *  - Provide replay tooling for remediation.
 *
 * Messages arrive here when:
 *  - retry_count >= 3 (terminal business flow executed, original routed here for visibility), or
 *  - maxReceiveCount exceeded on transient/external failures.
 */
@Configuration
class DeadLetterQueue(
    @Value("\${webhook.dlq.name:payment-notifications-dlq}") private val dlqName: String,
    @Value("\${webhook.dlq.retention-days:14}") private val retentionDays: Long,
    @Value("\${webhook.dlq.max-receive-count:3}") private val maxReceiveCount: Int,
    @Value("\${webhook.dlq.alarm-depth-threshold:0}") private val alarmDepthThreshold: Long
) {

    private val log: Logger = LoggerFactory.getLogger(DeadLetterQueue::class.java)

    private val messages = ConcurrentLinkedQueue<DeadLetterMessage>()
    private val totalReceived = AtomicLong(0)

    /**
     * Immutable representation of a permanently failed message routed to the DLQ.
     */
    data class DeadLetterMessage(
        val notificationId: String?,
        val eventType: String?,
        val payload: String,
        val failureReason: String,
        val retryCount: Int,
        val enqueuedAt: Instant = Instant.now()
    )

    /**
     * Route a permanently failed message to the DLQ, incrementing counters and
     * evaluating alarm thresholds.
     */
    fun deadLetter(message: DeadLetterMessage) {
        messages.add(message)
        val depth = totalReceivedIncrementAndDepth()

        log.error(
            "Message routed to DLQ '{}' [notificationId={}, eventType={}, reason={}, retryCount={}, depth={}]",
            dlqName,
            message.notificationId,
            message.eventType,
            message.failureReason,
            message.retryCount,
            depth
        )

        evaluateAlarm(depth)
    }

    /**
     * Convenience overload for callers who have raw failure context.
     */
    fun deadLetter(
        notificationId: String?,
        eventType: String?,
        payload: String,
        failureReason: String,
        retryCount: Int
    ) {
        deadLetter(
            DeadLetterMessage(
                notificationId = notificationId,
                eventType = eventType,
                payload = payload,
                failureReason = failureReason,
                retryCount = retryCount
            )
        )
    }

    /**
     * Current DLQ depth. Alarms should fire when this exceeds the configured threshold.
     */
    fun depth(): Long = messages.size.toLong()

    /**
     * Drain all messages for replay tooling / remediation. Removes messages as it snapshots.
     */
    fun drainForReplay(): List<DeadLetterMessage> {
        val drained = ArrayList<DeadLetterMessage>()
        while (true) {
            val next = messages.poll() ?: break
            drained.add(next)
        }
        log.info("Drained {} message(s) from DLQ '{}' for replay/remediation", drained.size, dlqName)
        return drained
    }

    /**
     * Non-destructive peek for inspection/monitoring dashboards.
     */
    fun peekAll(): List<DeadLetterMessage> = messages.toList()

    /**
     * Purge expired messages beyond the retention window. Intended to be invoked by a scheduled task.
     */
    fun purgeExpired(): Int {
        val cutoff = Instant.now().minusSeconds(retentionDays * 24 * 60 * 60)
        var purged = 0
        val iterator = messages.iterator()
        while (iterator.hasNext()) {
            val msg = iterator.next()
            if (msg.enqueuedAt.isBefore(cutoff)) {
                iterator.remove()
                purged++
            }
        }
        if (purged > 0) {
            log.info("Purged {} expired message(s) from DLQ '{}' (retention {} days)", purged, dlqName, retentionDays)
        }
        return purged
    }

    private fun totalReceivedIncrementAndDepth(): Long {
        totalReceived.incrementAndGet()
        return messages.size.toLong()
    }

    private fun evaluateAlarm(depth: Long) {
        if (depth > alarmDepthThreshold) {
            log.warn(
                "ALARM: DLQ '{}' depth {} exceeds threshold {} — manual remediation required (retention {} days)",
                dlqName,
                depth,
                alarmDepthThreshold,
                retentionDays
            )
        }
    }

    /**
     * Exposes this DLQ instance as a bean so downstream components (workers, retry queue)
     * can route terminal failures for visibility.
     */
    @Bean
    fun deadLetterQueue(): DeadLetterQueue = this

    /**
     * Metadata bean describing DLQ wiring; useful for health checks and diagnostics.
     */
    @Bean
    fun deadLetterQueueProperties(): DeadLetterQueueProperties =
        DeadLetterQueueProperties(
            name = dlqName,
            retentionDays = retentionDays,
            maxReceiveCount = maxReceiveCount,
            alarmDepthThreshold = alarmDepthThreshold
        )

    data class DeadLetterQueueProperties(
        val name: String,
        val retentionDays: Long,
        val maxReceiveCount: Int,
        val alarmDepthThreshold: Long
    )
}
