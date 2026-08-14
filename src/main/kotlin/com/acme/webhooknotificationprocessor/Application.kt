package com.acme.webhooknotificationprocessor

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class WebhookNotificationProcessorApplication

fun main(args: Array<String>) {
    runApplication<WebhookNotificationProcessorApplication>(*args)
}
