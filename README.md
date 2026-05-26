# Event-Driven en 5 min - Video 12

## Idempotence : Consumer idempotent vs non-idempotent

Projet de demonstration pour la serie YouTube **"Event-Driven en 5 min"** par [@Devalere](https://youtube.com/@Devalere).

---

### Architecture : 2 consumers, 1 topic, meme event

```
Producer                      Kafka                    2 Consumers
+-----------------------+   +----------------+   +-------------------------+
| POST /api/pay         |   |                |   | NaivePaymentConsumer    |
| POST /api/pay/duplicate|-->| payment-events |-->| (group: naive)          |
| POST /api/demo        |   |   (topic)      |   | PAS d'idempotence       |
+-----------------------+   |                |   | balance -= amount (x N) |
                            |                |   +-------------------------+
                            |                |   +-------------------------+
                            |                |-->| SafePaymentConsumer     |
                            |                |   | (group: safe)           |
                            +----------------+   | AVEC idempotence        |
                                                  | check processed_events  |
                                                  | balance -= amount (x 1) |
                                                  +-------------------------+
                                                             |
                                                             v
                                                  +---------------------+
                                                  | processed_events    |
                                                  | (table idempotence) |
                                                  | event_id PK         |
                                                  +---------------------+
                                                         H2 Database
```

### Le probleme demontre

```
Meme event envoye 3 fois (eventId = "abc123") :

NAIVE :
  Debit #1 : -100 EUR -> solde = 900
  Debit #2 : -100 EUR -> solde = 800   <-- DOUBLON !
  Debit #3 : -100 EUR -> solde = 700   <-- DOUBLON !
  Total debite : 300 EUR (au lieu de 100)

SAFE :
  Debit #1 : -100 EUR -> solde = 900
  IGNORE  : eventId "abc123" deja traite
  IGNORE  : eventId "abc123" deja traite
  Total debite : 100 EUR (correct)
```

### Lancer le projet

```bash
# 1. Demarrer Kafka (KRaft, sans Zookeeper)
docker-compose up -d

# 2. Lancer l'application
./mvnw spring-boot:run
```

### Tester

**1. Demo complete (recommande) :**
```bash
curl -X POST http://localhost:8080/api/demo
```
Publie 3 events uniques + 1 event en doublon x3. Attendez 2-3 secondes puis :
```bash
curl http://localhost:8080/api/compare
```

**2. Paiement unique :**
```bash
curl -X POST "http://localhost:8080/api/pay?customer=Devalere&amount=100"
```

**3. Simuler un doublon (meme event 3 fois) :**
```bash
curl -X POST "http://localhost:8080/api/pay/duplicate?customer=Alice&amount=200&times=5"
```

**4. Comparer les soldes :**
```bash
curl http://localhost:8080/api/compare
```

**5. Debug :**
```bash
curl http://localhost:8080/api/naive
curl http://localhost:8080/api/safe
curl http://localhost:8080/api/processed
```

### Points cles dans les logs

```
[PRODUCER] Event publie (1/3) : eventId=abc123, customer=Devalere, amount=100.0
[PRODUCER] Event publie (2/3) : eventId=abc123, customer=Devalere, amount=100.0
[PRODUCER] Event publie (3/3) : eventId=abc123, customer=Devalere, amount=100.0

[NAIVE] Event recu : eventId=abc123
[NAIVE] Debit #1 : -100.0 EUR -> nouveau solde = 900.0 EUR
[NAIVE] Event recu : eventId=abc123
[NAIVE] Debit #2 : -100.0 EUR -> nouveau solde = 800.0 EUR   <-- DOUBLON !
[NAIVE] Event recu : eventId=abc123
[NAIVE] Debit #3 : -100.0 EUR -> nouveau solde = 700.0 EUR   <-- DOUBLON !

[SAFE] Event recu : eventId=abc123
[SAFE] Debit #1 : -100.0 EUR -> nouveau solde = 900.0 EUR
[SAFE] Event recu : eventId=abc123
[SAFE] DOUBLON IGNORE : eventId=abc123 deja traite. Aucune action.
[SAFE] Event recu : eventId=abc123
[SAFE] DOUBLON IGNORE : eventId=abc123 deja traite. Aucune action.
```

### Concepts demontres

- **Consumer naive** : pas de verification, debite a chaque message
- **Consumer idempotent** : verifie l'eventId dans processed_events
- **processed_events table** : garde d'idempotence (eventId = PK)
- **@Transactional** : debit + sauvegarde eventId dans la meme transaction
- **Meme topic, 2 consumer groups** : chacun recoit tous les messages
- **Simulation de doublons** : meme eventId publie N fois

### Stack

- Java 17+ / Spring Boot 3.2.5
- Spring Kafka (KafkaTemplate + @KafkaListener)
- Spring Data JPA / H2
- Docker Compose (Kafka KRaft, sans Zookeeper)

---

*Made with love by Devalere - @Devalere*
