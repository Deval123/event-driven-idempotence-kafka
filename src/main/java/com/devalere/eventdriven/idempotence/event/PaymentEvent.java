package com.devalere.eventdriven.idempotence.event;

/**
 * Event de paiement publie sur Kafka.
 * L'eventId est la cle d'idempotence.
 */
public record PaymentEvent(
        String eventId,       // UUID unique pour chaque event
        String customer,
        double amount,
        String description
) {
}
