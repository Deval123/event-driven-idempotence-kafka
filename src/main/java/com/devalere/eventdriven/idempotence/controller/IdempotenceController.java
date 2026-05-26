package com.devalere.eventdriven.idempotence.controller;

import com.devalere.eventdriven.idempotence.config.KafkaConfig;
import com.devalere.eventdriven.idempotence.event.PaymentEvent;
import com.devalere.eventdriven.idempotence.repository.NaiveAccountRepository;
import com.devalere.eventdriven.idempotence.repository.ProcessedEventRepository;
import com.devalere.eventdriven.idempotence.repository.SafeAccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class IdempotenceController {

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final NaiveAccountRepository naiveAccountRepository;
    private final SafeAccountRepository safeAccountRepository;
    private final ProcessedEventRepository processedEventRepository;

    // =============================================
    //  PUBLIER UN EVENT (1 seule fois)
    // =============================================

    /**
     * Publie UN event de paiement.
     * Ex: POST /api/pay?customer=Devalere&amount=100
     */
    @PostMapping("/pay")
    public ResponseEntity<Map<String, String>> pay(
            @RequestParam String customer,
            @RequestParam double amount) {

        String eventId = UUID.randomUUID().toString().substring(0, 8);
        PaymentEvent event = new PaymentEvent(eventId, customer, amount, "Paiement unique");

        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, customer, event);
        log.info("[PRODUCER] Event publie : eventId={}, customer={}, amount={}", eventId, customer, amount);

        Map<String, String> result = new HashMap<>();
        result.put("eventId", eventId);
        result.put("status", "Event publie 1 fois");
        return ResponseEntity.ok(result);
    }

    // =============================================
    //  SIMULER DES DOUBLONS (le meme event N fois)
    // =============================================

    /**
     * Publie le MEME event 3 fois (simule un doublon at-least-once).
     * Ex: POST /api/pay/duplicate?customer=Devalere&amount=100
     *
     * Le Naive consumer debitera 3 fois (300 EUR).
     * Le Safe consumer debitera 1 seule fois (100 EUR).
     */
    @PostMapping("/pay/duplicate")
    public ResponseEntity<Map<String, String>> payDuplicate(
            @RequestParam String customer,
            @RequestParam double amount,
            @RequestParam(defaultValue = "3") int times) {

        String eventId = UUID.randomUUID().toString().substring(0, 8);
        PaymentEvent event = new PaymentEvent(eventId, customer, amount, "Paiement avec doublons simules");

        for (int i = 1; i <= times; i++) {
            kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, customer, event);
            log.info("[PRODUCER] Event publie ({}/{}) : eventId={}, customer={}, amount={}",
                    i, times, eventId, customer, amount);
        }

        Map<String, String> result = new HashMap<>();
        result.put("eventId", eventId);
        result.put("duplicates", times + " fois le meme eventId");
        result.put("expected_naive", "-" + (amount * times) + " EUR (debite " + times + " fois !)");
        result.put("expected_safe", "-" + amount + " EUR (debite 1 seule fois)");
        return ResponseEntity.ok(result);
    }

    // =============================================
    //  DEMO COMPLETE
    // =============================================

    /**
     * Demo : publie 3 events differents, puis 1 event en doublon 3 fois.
     * Montre clairement la difference entre naive et safe.
     */
    @PostMapping("/demo")
    public ResponseEntity<Map<String, String>> demo() {
        log.info("=== DEMO IDEMPOTENCE ===");

        // 3 events uniques
        String id1 = UUID.randomUUID().toString().substring(0, 8);
        String id2 = UUID.randomUUID().toString().substring(0, 8);
        String id3 = UUID.randomUUID().toString().substring(0, 8);

        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere",
                new PaymentEvent(id1, "Devalere", 50.00, "Achat 1"));
        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere",
                new PaymentEvent(id2, "Devalere", 75.00, "Achat 2"));
        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere",
                new PaymentEvent(id3, "Devalere", 25.00, "Achat 3"));

        // Maintenant le meme event envoye 3 fois (simule un doublon)
        String idDup = UUID.randomUUID().toString().substring(0, 8);
        PaymentEvent duplicate = new PaymentEvent(idDup, "Devalere", 100.00, "Achat 4 (DOUBLON x3)");

        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere", duplicate);
        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere", duplicate);
        kafkaTemplate.send(KafkaConfig.PAYMENT_TOPIC, "Devalere", duplicate);

        Map<String, String> result = new HashMap<>();
        result.put("events_uniques", "3 (50 + 75 + 25 = 150 EUR)");
        result.put("event_duplique", idDup + " envoye 3 fois (100 EUR)");
        result.put("total_attendu", "250 EUR de debits (150 + 100)");
        result.put("naive_resultat", "Solde = 1000 - 150 - 300 = 550 EUR (debite 6 fois !)");
        result.put("safe_resultat", "Solde = 1000 - 150 - 100 = 750 EUR (debite 4 fois)");
        result.put("message", "Consultez GET /api/compare pour voir le resultat apres quelques secondes");
        return ResponseEntity.ok(result);
    }

    // =============================================
    //  COMPARER LES DEUX CONSUMERS
    // =============================================

    /**
     * Compare le solde du compte naive vs safe.
     * La difference = l'impact des doublons.
     */
    @GetMapping("/compare")
    public ResponseEntity<Map<String, Object>> compare() {
        Map<String, Object> comparison = new HashMap<>();
        comparison.put("naive_accounts", naiveAccountRepository.findAll());
        comparison.put("safe_accounts", safeAccountRepository.findAll());
        comparison.put("processed_events", processedEventRepository.findAll());
        comparison.put("explication", "Le compte naive est debite a chaque message (meme doublon). Le compte safe ignore les doublons grace a processed_events.");
        return ResponseEntity.ok(comparison);
    }

    @GetMapping("/naive")
    public ResponseEntity<?> getNaive() {
        return ResponseEntity.ok(naiveAccountRepository.findAll());
    }

    @GetMapping("/safe")
    public ResponseEntity<?> getSafe() {
        return ResponseEntity.ok(safeAccountRepository.findAll());
    }

    @GetMapping("/processed")
    public ResponseEntity<?> getProcessed() {
        return ResponseEntity.ok(processedEventRepository.findAll());
    }
}
