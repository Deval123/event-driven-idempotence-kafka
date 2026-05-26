package com.devalere.eventdriven.idempotence.consumer;

import com.devalere.eventdriven.idempotence.config.KafkaConfig;
import com.devalere.eventdriven.idempotence.event.PaymentEvent;
import com.devalere.eventdriven.idempotence.model.NaiveAccount;
import com.devalere.eventdriven.idempotence.repository.NaiveAccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumer SANS idempotence.
 *
 * Chaque message recu est traite sans verification.
 * Si le meme event arrive 3 fois, le compte est debite 3 fois !
 *
 * balance = balance - amount (a chaque reception)
 *
 * C'est le "vieux distributeur" de l'analogie.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class NaivePaymentConsumer {

    private final NaiveAccountRepository accountRepository;

    @KafkaListener(topics = KafkaConfig.PAYMENT_TOPIC, groupId = "naive-consumer-group")
    @Transactional
    public void onPayment(PaymentEvent event) {
        log.warn("[NAIVE] Event recu : eventId={}, customer={}, amount={}",
                event.eventId(), event.customer(), event.amount());

        // Recuperer ou creer le compte
        NaiveAccount account = accountRepository.findById(event.customer())
                .orElse(NaiveAccount.builder()
                        .customer(event.customer())
                        .balance(1000.00)  // solde initial
                        .debitCount(0)
                        .build());

        // PAS DE VERIFICATION D'IDEMPOTENCE !
        // On debite a chaque fois, meme si c'est un doublon
        account.setBalance(account.getBalance() - event.amount());
        account.setDebitCount(account.getDebitCount() + 1);
        accountRepository.save(account);

        log.warn("[NAIVE] Debit #{} : -{} EUR -> nouveau solde = {} EUR (customer={})",
                account.getDebitCount(), event.amount(), account.getBalance(), event.customer());
    }
}
