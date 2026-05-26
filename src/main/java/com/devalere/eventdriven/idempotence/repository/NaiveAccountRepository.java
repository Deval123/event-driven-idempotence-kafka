package com.devalere.eventdriven.idempotence.repository;

import com.devalere.eventdriven.idempotence.model.NaiveAccount;
import org.springframework.data.jpa.repository.JpaRepository;

public interface NaiveAccountRepository extends JpaRepository<NaiveAccount, String> {
}
