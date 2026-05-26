package com.devalere.eventdriven.idempotence.repository;

import com.devalere.eventdriven.idempotence.model.SafeAccount;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SafeAccountRepository extends JpaRepository<SafeAccount, String> {
}
