package com.devalere.eventdriven.idempotence.repository;

import com.devalere.eventdriven.idempotence.model.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {
}
