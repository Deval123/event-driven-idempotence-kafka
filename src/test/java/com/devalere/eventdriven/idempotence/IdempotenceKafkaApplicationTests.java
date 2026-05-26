package com.devalere.eventdriven.idempotence;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"payment-events"},
        brokerProperties = {"listeners=PLAINTEXT://localhost:9095", "port=9095"}
)
@DirtiesContext
class IdempotenceKafkaApplicationTests {

    @Test
    void contextLoads() {
    }
}
