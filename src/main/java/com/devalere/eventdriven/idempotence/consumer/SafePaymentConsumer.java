package com.devalere.eventdriven.idempotence.consumer;

import com.devalere.eventdriven.idempotence.config.KafkaConfig;
import com.devalere.eventdriven.idempotence.event.PaymentEvent;
import com.devalere.eventdriven.idempotence.model.ProcessedEvent;
import com.devalere.eventdriven.idempotence.model.SafeAccount;
import com.devalere.eventdriven.idempotence.repository.ProcessedEventRepository;
import com.devalere.eventdriven.idempotence.repository.SafeAccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumer AVEC idempotence.
 *
 * Avant de traiter un event, on verifie si l'eventId a deja ete traite.
 * Si oui -> on ignore (log + return).
 * Si non -> on traite + on sauvegarde l'eventId dans processed_events.
 *
 * Meme si le meme event arrive 10 fois, le compte n'est debite qu'UNE seule fois.
 *
 * C'est le "distributeur moderne" de l'analogie : un ticket, une boisson.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class SafePaymentConsumer {

    private final SafeAccountRepository accountRepository;
    private final ProcessedEventRepository processedEventRepository;

    @KafkaListener(topics = KafkaConfig.PAYMENT_TOPIC, groupId = "safe-consumer-group")
    @Transactional
    public void onPayment(PaymentEvent event) {
        log.info("[SAFE] Event recu : eventId={}, customer={}, amount={}",
                event.eventId(), event.customer(), event.amount());

        // ====== GARDE D'IDEMPOTENCE ======
        if (processedEventRepository.existsById(event.eventId())) {
            log.info("[SAFE] DOUBLON IGNORE : eventId={} deja traite. Aucune action.",
                    event.eventId());
            return;
        }

        // Recuperer ou creer le compte
        SafeAccount account = accountRepository.findById(event.customer())
                .orElse(SafeAccount.builder()
                        .customer(event.customer())
                        .balance(1000.00)  // solde initial
                        .debitCount(0)
                        .build());

        // Debiter
        account.setBalance(account.getBalance() - event.amount());
        account.setDebitCount(account.getDebitCount() + 1);
        accountRepository.save(account);

        // Sauvegarder l'eventId (atomique avec le debit grace a @Transactional)
        processedEventRepository.save(ProcessedEvent.builder()
                .eventId(event.eventId())
                .eventType("PAYMENT_DEBIT")
                .build());

        log.info("[SAFE] Debit #{} : -{} EUR -> nouveau solde = {} EUR (customer={})",
                account.getDebitCount(), event.amount(), account.getBalance(), event.customer());
    }
}
