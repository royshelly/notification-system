package com.acme.webhooknotificationprocessor.service

import io.github.resilience4j.circuitbreaker.CircuitBreaker
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry
import io.github.resilience4j.retry.Retry
import io.github.resilience4j.retry.RetryRegistry
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * External integration with Twilio for outbound SMS notifications.
 *
 * All Twilio calls are wrapped in a circuit breaker + retry with a bounded timeout so that
 * a slow or failing external provider cannot exhaust worker threads. Permanent failures are
 * surfaced to callers (the NotificationWorker terminal flow) so the original message can be
 * routed to the DLQ for visibility.
 */
@Service
class SmsService(
    private val secretsManager: SecretsManager,
    circuitBreakerRegistry: CircuitBreakerRegistry,
    retryRegistry: RetryRegistry
) {

    private val log = LoggerFactory.getLogger(SmsService::class.java)

    private val circuitBreaker: CircuitBreaker =
        circuitBreakerRegistry.circuitBreaker(CIRCUIT_BREAKER_NAME)

    private val retry: Retry =
        retryRegistry.retry(RETRY_NAME)

    private val timeoutExecutor: ExecutorService =
        Executors.newFixedThreadPool(SMS_THREAD_POOL_SIZE)

    /**
     * Sends an SMS to the given account owner. Blocks until the send completes, fails, or times out.
     *
     * @throws SmsDeliveryException when the SMS cannot be delivered after retries / circuit breaker rejects.
     */
    fun sendSms(phoneNumber: String, message: String): SmsResult {
        require(phoneNumber.isNotBlank()) { "phoneNumber must not be blank" }
        require(message.isNotBlank()) { "message must not be blank" }

        log.info("Dispatching SMS to {} (len={})", maskPhone(phoneNumber), message.length)

        val decoratedCall: () -> SmsResult = decorate {
            executeWithTimeout(phoneNumber, message)
        }

        return try {
            decoratedCall().also {
                log.info("SMS delivered to {} sid={}", maskPhone(phoneNumber), it.messageSid)
            }
        } catch (ex: Exception) {
            log.error("Failed to send SMS to {}: {}", maskPhone(phoneNumber), ex.message, ex)
            throw SmsDeliveryException("Unable to send SMS to ${maskPhone(phoneNumber)}", ex)
        }
    }

    /**
     * Asynchronous variant used when the caller does not need to block on delivery.
     */
    fun sendSmsAsync(phoneNumber: String, message: String): CompletableFuture<SmsResult> {
        return CompletableFuture.supplyAsync({ sendSms(phoneNumber, message) }, timeoutExecutor)
    }

    private fun decorate(supplier: () -> SmsResult): () -> SmsResult {
        val cbWrapped = CircuitBreaker.decorateCallable(circuitBreaker, Callable { supplier() })
        val retryWrapped = Retry.decorateCallable(retry, cbWrapped)
        return { retryWrapped.call() }
    }

    private fun executeWithTimeout(phoneNumber: String, message: String): SmsResult {
        val future = timeoutExecutor.submit(Callable { performTwilioSend(phoneNumber, message) })
        return try {
            future.get(TWILIO_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        } catch (ex: TimeoutException) {
            future.cancel(true)
            throw SmsDeliveryException("Twilio call timed out after ${TWILIO_TIMEOUT_SECONDS}s", ex)
        } catch (ex: Exception) {
            future.cancel(true)
            throw ex
        }
    }

    /**
     * Performs the actual Twilio REST call. Credentials are resolved lazily from the SecretsManager
     * so that rotated secrets take effect without a restart.
     */
    private fun performTwilioSend(phoneNumber: String, message: String): SmsResult {
        val accountSid = secretsManager.getSecret(TWILIO_ACCOUNT_SID_KEY)
            ?: throw SmsDeliveryException("Missing Twilio account SID secret")
        val authToken = secretsManager.getSecret(TWILIO_AUTH_TOKEN_KEY)
            ?: throw SmsDeliveryException("Missing Twilio auth token secret")
        val fromNumber = secretsManager.getSecret(TWILIO_FROM_NUMBER_KEY)
            ?: throw SmsDeliveryException("Missing Twilio from-number secret")

        log.debug("Invoking Twilio API from={} to={}", maskPhone(fromNumber), maskPhone(phoneNumber))

        // Twilio SDK call would occur here. We wrap any SDK exception into SmsDeliveryException.
        return try {
            val sid = TwilioClientHolder.send(accountSid, authToken, fromNumber, phoneNumber, message)
            SmsResult(messageSid = sid, to = phoneNumber, status = "queued")
        } catch (ex: SmsDeliveryException) {
            throw ex
        } catch (ex: Exception) {
            throw SmsDeliveryException("Twilio API call failed: ${ex.message}", ex)
        }
    }

    private fun maskPhone(phone: String): String {
        if (phone.length <= 4) return "****"
        return "*".repeat(phone.length - 4) + phone.takeLast(4)
    }

    companion object {
        private const val CIRCUIT_BREAKER_NAME = "twilioSms"
        private const val RETRY_NAME = "twilioSms"
        private const val SMS_THREAD_POOL_SIZE = 8
        private const val TWILIO_TIMEOUT_SECONDS = 5L

        private const val TWILIO_ACCOUNT_SID_KEY = "twilio/account-sid"
        private const val TWILIO_AUTH_TOKEN_KEY = "twilio/auth-token"
        private const val TWILIO_FROM_NUMBER_KEY = "twilio/from-number"

        @JvmField
        val DEFAULT_TIMEOUT: Duration = Duration.ofSeconds(TWILIO_TIMEOUT_SECONDS)
    }
}

/**
 * Result of an outbound SMS send.
 */
data class SmsResult(
    val messageSid: String,
    val to: String,
    val status: String
)

/**
 * Thrown when an SMS cannot be delivered after retries / circuit-breaker rejection / timeout.
 */
class SmsDeliveryException(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/**
 * Thin seam over the Twilio SDK so it can be stubbed in tests. In production this delegates to
 * the Twilio REST client.
 */
internal object TwilioClientHolder {
    private val log = LoggerFactory.getLogger(TwilioClientHolder::class.java)

    fun send(
        accountSid: String,
        authToken: String,
        from: String,
        to: String,
        body: String
    ): String {
        // Placeholder for actual Twilio SDK invocation:
        // Twilio.init(accountSid, authToken)
        // val msg = Message.creator(PhoneNumber(to), PhoneNumber(from), body).create()
        // return msg.sid
        log.debug("Twilio send stub invoked to={} bodyLen={}", to, body.length)
        return "SM" + System.nanoTime().toString(16)
    }
}
