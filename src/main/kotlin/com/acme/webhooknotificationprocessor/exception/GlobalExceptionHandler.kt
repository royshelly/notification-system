```kotlin
package com.acme.webhooknotificationprocessor.exception

import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.validation.FieldError
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.context.request.WebRequest
import java.time.Instant

/**
 * Consistent error envelope returned for all handled exceptions.
 */
data class ErrorResponse(
    val timestamp: String = Instant.now().toString(),
    val status: Int,
    val error: String,
    val rule: String? = null,
    val message: String,
    val retry: Boolean,
    val dlq: Boolean,
    val path: String? = null,
    val details: Map<String, Any?>? = null
)

// ---------------------------------------------------------------------------
// Domain exceptions mapped to the business rules
// ---------------------------------------------------------------------------

/** rule: notification_without_payment_id -> 400, no retry, no dlq */
class MissingPaymentIdException(
    message: String = "Notification is missing a required payment_id"
) : RuntimeException(message)

/** rule: duplicate_notification -> 200, no retry, no dlq (idempotent cached response) */
class DuplicateNotificationException(
    val cachedResponse: Any? = null,
    message: String = "Duplicate notification; returning cached idempotent response"
) : RuntimeException(message)

/** rule: retry_count < 3 -> 202, retry, no dlq */
class RetryableProcessingException(
    val retryCount: Int,
    val nextBackoffMillis: Long,
    message: String = "Transient failure; message enqueued for retry"
) : RuntimeException(message)

/** rule: retry_count >= 3 -> 409, no retry, dlq (terminal flow) */
class TerminalProcessingException(
    val retryCount: Int,
    message: String = "Retry limit exhausted; executing terminal flow and routing to DLQ"
) : RuntimeException(message)

/** Ingestion-side infra failure -> 5xx so Stripe retries (outer safety net). */
class IngestionInfrastructureException(
    message: String = "Ingestion-side infrastructure failure",
    cause: Throwable? = null
) : RuntimeException(message, cause)

// ---------------------------------------------------------------------------
// Global handler
// ---------------------------------------------------------------------------

@RestControllerAdvice
class GlobalExceptionHandler {

    private val log = LoggerFactory.getLogger(GlobalExceptionHandler::class.java)

    // --- 400: notification_without_payment_id -----------------------------
    @ExceptionHandler(MissingPaymentIdException::class)
    fun handleMissingPaymentId(
        ex: MissingPaymentIdException,
        request: WebRequest
    ): ResponseEntity<ErrorResponse> {
        log.warn("Rejecting notification synchronously (missing payment_id): {}", ex.message)
        val body = ErrorResponse(
            status = HttpStatus.BAD_REQUEST.value(),
            error = HttpStatus.BAD_REQUEST.reasonPhrase,
            rule = "notification_without_payment_id",
            message = ex.message ?: "Missing payment_id",
            retry = false,
            dlq = false,
            path = request.path()
        )
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body)
    }

    // --- 400: bean validation failures ------------------------------------
    @ExceptionHandler(MethodArgumentNotValidException::class)
    fun handleValidation(
        ex: MethodArgumentNotValidException,
        request: WebRequest
    ): ResponseEntity<ErrorResponse> {
        val fieldErrors = ex.bindingResult.allErrors.associate {
            val field = (it as? FieldError)?.field ?: it.objectName
            field to (it.defaultMessage ?: "invalid")
        }
        log.warn("Validation failure, rejecting synchronously: {}", fieldErrors)
        val body = ErrorResponse(
            status = HttpStatus.BAD_REQUEST.value(),
            error = HttpStatus.BAD_REQUEST.reasonPhrase,
            rule = "validation_error",
            message = "Request validation failed",
            retry = false,
            dlq = false,
            path = request.path(),
            details = fieldErrors
        )
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body)
    }

    // --- 400: malformed body ----------------------------------------------
    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun handleUnreadable(
        ex: HttpMessageNotReadableException,
        request: WebRequest
    ): ResponseEntity<ErrorResponse> {
        log.warn("Malformed request body, rejecting synchronously: {}", ex.message)
        val body = ErrorResponse(
            status = HttpStatus.BAD_REQUEST.value(),
            error = HttpStatus.BAD_REQUEST.reasonPhrase,
            rule = "malformed_request",
            message = "Malformed or unreadable request body",
            retry = false,
            dlq = false,
            path = request.path()
        )
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body)
    }

    // --- 200: duplicate_notification (idempotent cached response) ---------
    @ExceptionHandler(DuplicateNotificationException::class)
    fun handleDuplicate(
        ex: DuplicateNotificationException
