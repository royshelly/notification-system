package com.acme.webhooknotificationprocessor.repository

import com.acme.webhooknotificationprocessor.domain.Account
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.util.Optional
import java.util.UUID

@Repository
interface AccountRepository : JpaRepository<Account, UUID> {
    fun findByOwnerPhone(ownerPhone: String): Optional<Account>
}
