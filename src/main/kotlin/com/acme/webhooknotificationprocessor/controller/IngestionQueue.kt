package com.acme.webhooknotificationprocessor.controller

import com.acme.webhooknotificationprocessor.config.DeadLetterQueue
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Component
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * IngestionQueue
 *
 * An in-process durable buffer emulating an SQS queue (with DLQ) for asynchronous
 * webhook notification processing. Provides:
 *  - at-least-once delivery
 *  - visibility timeout (in-flight messages become visible again on expiry)
 *  - poison-message routing to the DLQ after maxReceiveCount is exceeded
 *
 * Exposed as a @RestController so operators/tooling can inspect, enqueue, poll,
 * acknowledge and inspect DLQ state for remediation/replay.
 */
@RestController
@RequestMapping("/internal/ingestion-queue")
@Component
class IngestionQueue(
    private val deadLetterQueue: DeadLetterQueue
) {

    private val log = LoggerFactory.getLogger(IngestionQueue::class.java)

    companion object {
        private const val MAX_RECEIVE_COUNT = 3
        private const val DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 30L
    }

    /**
     * Envelope wrapping a queued notification payload plus delivery metadata
     * required to emulate SQS semantics.
     */
    data class QueueMessage(
        val messageId: String,
        val payload: String,
        val enqueuedAt: Instant,
        @Volatile var receiveCount: Int = 0,
        @Volatile var visibleAfter: Instant = Instant.now()
    )

    private val ready = LinkedBlockingQueue<QueueMessage>()
    private val inFlight = ConcurrentHashMap<String, QueueMessage>()

    private val enqueuedCount = AtomicLong(0)
    private val ackedCount = AtomicLong(0)
    private val dlqRoutedCount = AtomicLong(0)

    // ---------------------------------------------------------------------
    // Programmatic API (used by workers / other services in-process)
    // ---------------------------------------------------------------------

    /**
     * Durably buffer a notification for async processing.
     * @return the assigned messageId.
     */
    fun enqueue(payload: String): String {
        require(payload.isNotBlank()) { "payload must not be blank" }
        val message = QueueMessage(
            messageId = UUID.randomUUID().toString(),
            payload = payload,
            enqueuedAt = Instant.now()
        )
        ready.offer(message)
        enqueuedCount.incrementAndGet()
        log.debug("Enqueued message id={} depth={}", message.messageId, ready.size)
        return message.messageId
    }

    /**
     * Poll for the next visible message, moving it in-flight with a visibility timeout.
     * Emulates at-least-once delivery: if not acked before the timeout the message
     * becomes visible again. Poison messages (receiveCount > MAX_RECEIVE_COUNT)
     * are routed to the DLQ transparently.
     */
    fun poll(visibilityTimeoutSeconds: Long = DEFAULT_VISIBILITY_TIMEOUT_SECONDS): QueueMessage? {
        requeueExpiredInFlight()

        val now = Instant.now()
        val message = drainNextVisible(now) ?: return null

        message.receiveCount += 1

        if (message.receiveCount > MAX_RECEIVE_COUNT) {
            routeToDlq(message, "maxReceiveCount exceeded (${message.receiveCount})")
            // Recurse to attempt to deliver the next available message.
            return poll(visibilityTimeoutSeconds)
        }

        message.visibleAfter = now.plusSeconds(visibilityTimeoutSeconds)
        inFlight[message.messageId] = message
        log.debug(
            "Delivered message id={} receiveCount={} visibleAfter={}",
            message.messageId, message.receiveCount, message.visibleAfter
        )
        return message
    }

    /**
     * Acknowledge successful processing; permanently removes the message.
     * @return true if the message was in-flight and removed.
     */
    fun acknowledge(messageId: String): Boolean {
        val removed = inFlight.remove(messageId) != null
        if (removed) {
            ackedCount.incrementAndGet()
            log.debug("Acknowledged message id={}", messageId)
        } else {
            log.warn("Acknowledge for unknown/expired message id={}", messageId)
        }
        return removed
    }

    /**
     * Explicitly fail a message so it either becomes visible for retry or is routed
     * to the DLQ once the receive threshold is exceeded.
     */
    fun fail(messageId: String, reason: String) {
        val message = inFlight.remove(messageId)
        if (message == null) {
            log.warn("Fail for unknown/expired message id={}", messageId)
            return
        }
        if (message.receiveCount >= MAX_RECEIVE_COUNT) {
            routeToDlq(message, reason)
        } else {
            message.visibleAfter = Instant.now()
            ready.offer(message)
            log.info(
                "Message id={} returned to queue for retry (receiveCount={}) reason={}",
                message.messageId, message.receiveCount, reason
            )
        }
    }

    fun depth(): Int = ready.size

    fun inFlightCount(): Int = inFlight.size

    // ---------------------------------------------------------------------
    // Internal helpers
    // ---------------------------------------------------------------------

    private fun drainNextVisible(now: Instant): QueueMessage? {
        // Poll a single visible message; if the head is not yet visible it will
        // have been re-added by requeueExpiredInFlight, so the ready queue only
        // ever contains currently visible messages.
        val message = ready.poll() ?: return null
        return if (!message.visibleAfter.isAfter(now)) {
            message
        } else {
            // Not yet visible; put it back and report nothing available.
            ready.offer(message)
            null
        }
    }

    private fun requeueExpiredInFlight() {
        val now = Instant.now()
        val expired = inFlight.values.filter { !it.visibleAfter.isAfter(now) }
        for (message in expired) {
            if (inFlight.remove(message.messageId) != null) {
                log.info(
                    "Visibility timeout expired for message id={}; returning to queue (receiveCount={})",
                    message.messageId, message.receiveCount
                )
                ready.offer(message)
            }
        }
    }

    private fun routeToDlq(message: QueueMessage, reason: String) {
        try {
            deadLetterQueue.send(message.messageId, message.payload, reason)
            dlqRoutedCount.incrementAndGet()
            log.error(
                "Routed poison message id={} to DLQ after {} receives reason={}",
                message.messageId, message.receiveCount, reason
            )
        } catch (ex: Exception) {
            // Do not lose the message: re-queue so it can be retried/routed later.
            log.error("Failed to route message id={} to DLQ; re-queuing", message.messageId, ex)
            message.visibleAfter = Instant.now().plusSeconds(DEFAULT_VISIBILITY_TIMEOUT_SECONDS)
            ready.offer(message)
        }
    }

    // ---------------------------------------------------------------------
    // REST endpoints (operations / tooling)
    // ---------------------------------------------------------------------

    @PostMapping("/messages")
    fun enqueueMessage(@RequestBody payload: String?): ResponseEntity<Map<String, Any>> {
        if (payload.isNullOrBlank()) {
            log.warn("Rejected enqueue: blank payload")
            return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(mapOf("error" to "payload must not be blank"))
        }
        return try {
            val id = enqueue(payload)
            ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(mapOf("messageId" to id, "depth" to depth()))
        } catch (ex: IllegalArgumentException) {
            ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(mapOf("error" to (ex.message ?: "invalid payload")))
        } catch (ex: Exception) {
            log.error("Ingestion infra failure on enqueue", ex)
            ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(mapOf("error" to "ingestion failure"))
        }
    }

    @GetMapping("/messages/next")
    fun pollMessage(
        @RequestParam(name = "visibilityTimeoutSeconds", required = false) visibilityTimeout: Long?
    ): ResponseEntity<Any> {
        val timeout = visibilityTimeout ?: DEFAULT_VISIBILITY_TIMEOUT_SECONDS
        if (timeout <= 0) {
            return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(mapOf("error" to "visibilityTimeoutSeconds must be positive"))
        }
        return try {
            val message = poll(timeout)
            if (message == null) {
                ResponseEntity.status(HttpStatus.NO_CONTENT).build()
            } else {
                ResponseEntity.ok(
                    mapOf(
                        "messageId" to message.messageId,
                        "payload" to message.payload,
                        "receiveCount" to message.receiveCount,
                        "enqueuedAt" to message.enqueuedAt.toString(),
                        "visibleAfter" to message.visibleAfter.toString()
                    )
                )
            }
        } catch (ex: Exception) {
            log.error("Ingestion infra failure on poll", ex)
            ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(mapOf("error" to "ingestion failure"))
        }
    }

    @PostMapping("/messages/{messageId}/ack")
    fun ackMessage(@PathVariable messageId: String): ResponseEntity<Map<String, Any>> {
        if (messageId.isBlank()) {
            return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(mapOf("error" to "messageId must not be blank"))
        }
        val acked = acknowledge(messageId)
        return if (acked) {
            ResponseEntity.ok(mapOf("messageId" to messageId, "status" to "acknowledged"))
        } else {
            ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(mapOf("error" to "message not in-flight", "messageId" to messageId))
        }
