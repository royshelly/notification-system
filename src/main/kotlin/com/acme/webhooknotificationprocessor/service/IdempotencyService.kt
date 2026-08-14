package com.acme.webhooknotificationprocessor.service

import com.acme.webhooknotificationprocessor.repository.NotificationRepository
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Duration
import java.util.Optional

/**
 * Deduplication service implementing exactly-once semantics over at-least-once delivery.
 *
 * Strategy: composite key (notification_id, event_type).
 * Store: Redis (hot cache, short TTL) backed by PostgreSQL (durable unique constraint).
 */
@Service
class IdempotencyService(
    private val redisTemplate: StringRedisTemplate,
    private val notificationRepository: NotificationRepository
) {

    private val log = LoggerFactory.getLogger(IdempotencyService::class.java)

    companion object {
        private const val CACHE_PREFIX = "idem:"
        private val CACHE_TTL: Duration = Duration.ofMinutes(30)
    }

    /**
     * Compute the composite idempotency key from notification id and event type.
     */
    fun compositeKey(notificationId: String, eventType: String): String {
        require(notificationId.isNotBlank()) { "notificationId must not be blank" }
        require(eventType.isNotBlank()) { "eventType must not be blank" }
        return "$notificationId:$eventType"
    }

    private fun cacheKey(compositeKey: String): String = "$CACHE_PREFIX$compositeKey"

    /**
     * Look up an existing processing result for the given composite key.
     * Checks the hot Redis cache first, then falls back to the durable PostgreSQL store.
     *
     * @return the cached response body if this notification was already processed, otherwise null.
     */
    fun findCachedResult(notificationId: String, eventType: String): String? {
        val key = compositeKey(notificationId, eventType)
        val cKey = cacheKey(key)

        val cached: String? = try {
            redisTemplate.opsForValue().get(cKey)
        } catch (ex: Exception) {
            // Redis being unavailable must not block processing; fall through to DB.
            log.warn("Redis lookup failed for key={}, falling back to DB: {}", key, ex.message)
            null
        }

        if (cached != null) {
            log.debug("Idempotency hit in Redis for key={}", key)
            return cached
        }

        val durable: Optional<String> = notificationRepository.findCachedResponse(notificationId, eventType)
        if (durable.isPresent) {
            val response = durable.get()
            log.debug("Idempotency hit in PostgreSQL for key={}, re-warming cache", key)
            warmCache(cKey, response)
            return response
        }

        log.debug("No idempotency record found for key={}", key)
        return null
    }

    /**
     * Convenience predicate: true when this notification has already been processed.
     */
    fun isDuplicate(notificationId: String, eventType: String): Boolean =
        findCachedResult(notificationId, eventType) != null

    /**
     * Persist the processing result durably (PostgreSQL unique constraint enforces dedupe)
     * and populate the hot Redis cache.
     *
     * @return the effective cached response — either the one just stored, or the previously
     *         stored value if a concurrent writer won the race (unique-constraint violation).
     */
    @Transactional
    fun storeResult(
        notificationId: String,
        eventType: String,
        responseBody: String
    ): String {
        val key = compositeKey(notificationId, eventType)
        val cKey = cacheKey(key)

        return try {
            notificationRepository.saveIdempotentResult(notificationId, eventType, responseBody)
            warmCache(cKey, responseBody)
            log.debug("Stored idempotent result for key={}", key)
            responseBody
        } catch (ex: DataIntegrityViolationException) {
            // Lost the race against a concurrent processor; return the winner's cached value.
            log.info("Concurrent duplicate detected on store for key={}, returning existing result", key)
            val existing = notificationRepository.findCachedResponse(notificationId, eventType)
            if (existing.isPresent) {
                warmCache(cKey, existing.get())
                existing.get()
            } else {
                // Extremely rare: constraint fired but no row readable in this tx; keep our body.
                log.warn("Unique violation for key={} but no existing row found; returning local result", key)
                responseBody
            }
        }
    }

    private fun warmCache(cKey: String, value: String) {
        try {
            redisTemplate.opsForValue().set(cKey, value, CACHE_TTL)
        } catch (ex: Exception) {
            // Cache is best-effort; durable store remains the source of truth.
            log.warn("Failed to warm Redis cache for key={}: {}", cKey, ex.message)
        }
    }

    /**
     * Remove idempotency state for a composite key. Intended for DLQ replay / remediation tooling.
     */
    @Transactional
    fun evict(notificationId: String, eventType: String) {
        val key = compositeKey(notificationId, eventType)
        try {
            redisTemplate.delete(cacheKey(key))
        } catch (ex: Exception) {
            log.warn("Failed to evict Redis key={}: {}", key, ex.message)
        }
        notificationRepository.deleteIdempotentResult(notificationId, eventType)
        log.info("Evicted idempotency record for key={}", key)
    }
}
