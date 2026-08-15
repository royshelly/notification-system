package com.acme.webhooknotificationprocessor.exception

import com.acme.webhooknotificationprocessor.dto.ErrorResponse
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.MissingRequestHeaderException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.server.ResponseStatusException

class ValidationException(message: String) : RuntimeException(message)

class InvalidApiKeyException(message: String = "Invalid or missing API key") : RuntimeException(message)

class RetryExhaustedException(
    val paymentId: String?,
    message: String = "Retry count exhausted; account deactivated"
) : RuntimeException(message)

class DuplicateNotificationException(
    val paymentId: String?,
    message: String = "Duplicate payment notification; idempotent replay"
) : RuntimeException(message)

class NotificationNotFoundException(message: String = "Notification not found") : RuntimeException(message)

@RestControllerAdvice
class GlobalExceptionHandler {

    private val log = LoggerFactory.getLogger(GlobalExceptionHandler::class.java)

    private fun build(status: HttpStatus, message: String?): ResponseEntity<ErrorResponse> {
        val body = ErrorResponse(
            status = status.value(),
            error = status.reasonPhrase,
            message = message ?: status.reasonPhrase
        )
        return ResponseEntity.status(status).body(body)
    }

    @ExceptionHandler(ResponseStatusException::class)
    fun handleResponseStatus(ex: ResponseStatusException): ResponseEntity<ErrorResponse> {
        val status = HttpStatus.valueOf(ex.statusCode.value())
        log.warn("ResponseStatusException: {} {}", status, ex.reason)
        return build(status, ex.reason)
    }

    @ExceptionHandler(ValidationException::class)
    fun handleValidation(ex: ValidationException): ResponseEntity<ErrorResponse> {
        log.warn("Validation failed: {}", ex.message)
        return build(HttpStatus.BAD_REQUEST, ex.message)
    }

    @ExceptionHandler(MethodArgumentNotValidException::class)
    fun handleMethodArgumentNotValid(ex: MethodArgumentNotValidException): ResponseEntity<ErrorResponse> {
        val message = ex.bindingResult.fieldErrors
            .joinToString("; ") { "${it.field}: ${it.defaultMessage}" }
            .ifBlank { "Request validation failed" }
        log.warn("Request body validation failed: {}", message)
        return build(HttpStatus.BAD_REQUEST, message)
    }

    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun handleUnreadable(ex: HttpMessageNotReadableException): ResponseEntity<ErrorResponse> {
        log.warn("Malformed request body: {}", ex.message)
        return build(HttpStatus.BAD_REQUEST, "Malformed or unreadable request body")
    }

    @ExceptionHandler(MissingRequestHeaderException::class)
    fun handleMissingHeader(ex: MissingRequestHeaderException): ResponseEntity<ErrorResponse> {
        log.warn("Missing required header: {}", ex.headerName)
        return build(HttpStatus.BAD_REQUEST, "Missing required header: ${ex.headerName}")
    }

    @ExceptionHandler(InvalidApiKeyException::class)
    fun handleInvalidApiKey(ex: InvalidApiKeyException): ResponseEntity<ErrorResponse> {
        log.warn("Authentication rejected: {}", ex.message)
        return build(HttpStatus.UNAUTHORIZED, ex.message)
    }

    @ExceptionHandler(RetryExhaustedException::class)
    fun handleRetryExhausted(ex: RetryExhaustedException): ResponseEntity<ErrorResponse> {
        log.error("Retry exhausted for paymentId={}: {}", ex.paymentId, ex.message)
        return build(HttpStatus.CONFLICT, ex.message)
    }

    @ExceptionHandler(DuplicateNotificationException::class)
    fun handleDuplicate(ex: DuplicateNotificationException): ResponseEntity<ErrorResponse> {
        log.info("Duplicate notification (idempotent replay) for paymentId={}", ex.paymentId)
        return build(HttpStatus.CONFLICT, ex.message)
    }

    @ExceptionHandler(DataIntegrityViolationException::class)
    fun handleDataIntegrity(ex: DataIntegrityViolationException): ResponseEntity<ErrorResponse> {
        log.info("Data integrity violation treated as idempotent replay: {}", ex.mostSpecificCause.message)
        return build(HttpStatus.CONFLICT, "Duplicate payment notification; idempotent replay")
    }

    @ExceptionHandler(NotificationNotFoundException::class)
    fun handleNotFound(ex: NotificationNotFoundException): ResponseEntity<ErrorResponse> {
        log.warn("Notification not found: {}", ex.message)
        return build(HttpStatus.NOT_FOUND, ex.message)
    }

    @ExceptionHandler(Exception::class)
    fun handleGeneric(ex: Exception): ResponseEntity<ErrorResponse> {
        log.error("Unhandled exception", ex)
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred")
    }
}
