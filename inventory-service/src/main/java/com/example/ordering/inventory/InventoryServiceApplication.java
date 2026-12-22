package com.example.ordering.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

// Scan the shared library (outbox, inbox, codec, Kafka config) in addition to this service's own package.
@SpringBootApplication(scanBasePackages = "com.example.ordering")
@EntityScan("com.example.ordering")
@EnableJpaRepositories("com.example.ordering")
public class InventoryServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
