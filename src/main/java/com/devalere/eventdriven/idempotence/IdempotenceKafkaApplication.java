package com.devalere.eventdriven.idempotence;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class IdempotenceKafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(IdempotenceKafkaApplication.class, args);
    }
}
