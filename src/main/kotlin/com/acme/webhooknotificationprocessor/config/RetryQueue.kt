package com.acme.webhooknotificationprocessor.config

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Instant
import java.util.concurrent.DelayQueue
import java.util.concurrent.Delayed
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * In-process emulation of an SQS delay queue used to hold retry-eligible payment
 * notifications with a per-message delay following an exponential backoff schedule
 * (1s, 2s, 4s, 8s). Tracks retry_count per message and routes exhausted messages to
 * the [DeadLetterQueue].
 *
 * NOTE: This mirrors the SQS DelaySeconds + maxReceiveCount behaviour so the business
 * rules described in the error-handling context can be exercised locally.
 */
@Configuration
class RetryQueue(
    private val deadLetterQueue: DeadLetterQueue,
    @Value("\${retry.max-retries:3}") private val maxRetries: Int
) {

    private val log = LoggerFactory.getLogger(RetryQueue::class.java)

    /** Exponential backoff delays in seconds, indexed by retry_count. */
    private val backoffSeconds = longArrayOf(1L, 2L, 4L, 8L)

    private val queue: DelayQueue<RetryableMessage> = DelayQueue()

    /**
     * Enqueue a notification payload for retry. Increments retry_count and computes the
     * per-message delay. If the retry budget is exhausted the message is routed to the DLQ.
     *
     * @return true if the message was scheduled for retry, false if it was dead-lettered.
     */
    fun enqueue(payload: String, notificationId: String, eventType: String, currentRetryCount: Int): Boolean {
        val nextRetryCount = currentRetryCount + 1
        if (currentRetryCount >= maxRetries) {
            log.warn(
                "Retry budget exhausted for notificationId={} eventType={} retryCount={}; routing to DLQ",
                notificationId, eventType, currentRetryCount
            )
            deadLetterQueue.send(payload, notificationId, eventType, currentRetryCount)
            return false
        }

        val delayIndex = currentRetryCount.coerceIn(0, backoffSeconds.size - 1)
        val delaySeconds = backoffSeconds[delayIndex]
        val message = RetryableMessage(
            payload = payload,
            notificationId = notificationId,
            eventType = eventType,
            retryCount = nextRetryCount,
            delaySeconds = delaySeconds
        )
        queue.put(message)
        log.info(
            "Scheduled retry for notificationId={} eventType={} retryCount={} delaySeconds={}",
            notificationId, eventType, nextRetryCount, delaySeconds
        )
        return true
    }

    /**
     * Blocking poll that returns the next message whose delay has elapsed, or null if the
     * timeout expires before any message becomes available.
     */
    fun poll(timeout: Long, unit: TimeUnit): RetryableMessage? = queue.poll(timeout, unit)

    /** Non-blocking retrieval of a ready message, or null. */
    fun pollReady(): RetryableMessage? = queue.poll()

    /** Current number of in-flight retry messages (both delayed and ready). */
    fun depth(): Int = queue.size

    @Bean
    fun retryQueueInstance(): RetryQueue = this

    /**
     * A single retry-eligible message carrying its own scheduled visibility time.
     */
    class RetryableMessage(
        val payload: String,
        val notificationId: String,
        val eventType: String,
        val retryCount: Int,
        delaySeconds: Long
    ) : Delayed {

        private val availableAtMillis: Long = Instant.now().toEpochMilli() + (delaySeconds * 1000L)
        private val sequence: Long = SEQUENCER.incrementAndGet().toLong()

        override fun getDelay(unit: TimeUnit): Long {
            val remainingMillis = availableAtMillis - Instant.now().toEpochMilli()
            return unit.convert(remainingMillis, TimeUnit.MILLISECONDS)
        }

        override fun compareTo(other: Delayed): Int {
            if (other === this) return 0
            if (other is RetryableMessage) {
                val diff = this.availableAtMillis - other.availableAtMillis
                return when {
                    diff < 0 -> -1
                    diff > 0 -> 1
                    else -> this.sequence.compareTo(other.sequence)
                }
            }
            val diff = getDelay(TimeUnit.MILLISECONDS) - other.getDelay(TimeUnit.MILLISECONDS)
            return diff.compareTo(0L)
        }

        companion object {
            private val SEQUENCER = AtomicInteger(0)
        }
    }
}
