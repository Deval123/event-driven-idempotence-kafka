package com.devalere.eventdriven.idempotence.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Compte AVEC idempotence.
 * Avant de debiter, on verifie si l'eventId a deja ete traite.
 * Si oui, on ignore. Si non, on debite et on sauvegarde l'eventId.
 */
@Entity
@Table(name = "safe_accounts")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class SafeAccount {

    @Id
    private String customer;

    private double balance;

    private int debitCount;  // combien de fois on a debite (pour la demo)
}
