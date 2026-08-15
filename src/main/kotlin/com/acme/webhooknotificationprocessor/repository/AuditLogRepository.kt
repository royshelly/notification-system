package com.acme.webhooknotificationprocessor.repository

import com.acme.webhooknotificationprocessor.domain.AuditLog
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.util.UUID

@Repository
interface AuditLogRepository : JpaRepository<AuditLog, Long> {
    fun findByNotificationId(notificationId: UUID): List<AuditLog>
}
