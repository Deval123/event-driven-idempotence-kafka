package com.devalere.eventdriven.idempotence.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Compte SANS idempotence.
 * Chaque message recu est traite : balance = balance - amount.
 * Si un doublon arrive, le montant est debite 2 fois !
 */
@Entity
@Table(name = "naive_accounts")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class NaiveAccount {

    @Id
    private String customer;

    private double balance;

    private int debitCount;  // combien de fois on a debite (pour la demo)
}
