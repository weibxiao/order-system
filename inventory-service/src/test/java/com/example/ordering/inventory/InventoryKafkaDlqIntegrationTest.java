package com.example.ordering.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.test.context.TestPropertySource;

@SpringJUnitConfig(classes = InventoryKafkaDlqIntegrationTest.KafkaTestConfig.class)
@TestPropertySource(properties = {
        "inventory.kafka.retry.max-retries=2",
        "inventory.kafka.retry.initial-interval-ms=10",
        "inventory.kafka.retry.multiplier=2.0",
        "inventory.kafka.retry.max-interval-ms=50"
})
@EmbeddedKafka(partitions = 3, topics = {"inventory.commands", "inventory.commands.DLT"})
class InventoryKafkaDlqIntegrationTest {

    private static final String DLT_TOPIC = "inventory.commands.DLT";

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired RetryProbe probe;
    private Consumer<String, String> dltConsumer;

    @AfterEach
    void closeConsumer() {
        if (dltConsumer != null) dltConsumer.close();
    }

    @Test
    void retriesTransientFailureThenPublishesOriginalRecordToDlt() throws Exception {
        String key = "order-42";
        String value = "original-inventory-command";
        kafkaTemplate.send("inventory.commands", 1, key, value).get(10, TimeUnit.SECONDS);

        assertThat(probe.completed.await(10, TimeUnit.SECONDS)).isTrue();
        var consumerProps = KafkaTestUtils.consumerProps("inventory-dlt-test-" + UUID.randomUUID(), "false", broker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        dltConsumer = new KafkaConsumer<>(consumerProps, new StringDeserializer(), new StringDeserializer());
        dltConsumer.subscribe(java.util.List.of(DLT_TOPIC));

        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        org.apache.kafka.clients.consumer.ConsumerRecord<String, String> deadLetter = null;
        while (System.nanoTime() < deadline && deadLetter == null) {
            var records = dltConsumer.poll(Duration.ofMillis(250));
            for (var record : records) {
                deadLetter = record;
                break;
            }
        }

        assertThat(probe.attempts.get()).isEqualTo(3);
        assertThat(deadLetter).isNotNull();
        assertThat(deadLetter.key()).isEqualTo(key);
        assertThat(deadLetter.value()).isEqualTo(value);
        assertThat(deadLetter.partition()).isEqualTo(1);
    }

    @TestConfiguration
    @EnableKafka
    @Import(InventoryKafkaConfiguration.class)
    static class KafkaTestConfig {
        @Bean
        ProducerFactory<String, String> producerFactory(EmbeddedKafkaBroker broker) {
            Map<String, Object> props = KafkaTestUtils.producerProps(broker);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            return new DefaultKafkaProducerFactory<>(props);
        }

        @Bean
        KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> factory) {
            return new KafkaTemplate<>(factory);
        }

        @Bean
        ConsumerFactory<String, String> consumerFactory(EmbeddedKafkaBroker broker) {
            Map<String, Object> props = KafkaTestUtils.consumerProps("inventory-command-test", "false", broker);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            return new DefaultKafkaConsumerFactory<>(props);
        }

        @Bean
        RetryProbe retryProbe() {
            return new RetryProbe();
        }
    }

    static class RetryProbe {
        final AtomicInteger attempts = new AtomicInteger();
        final CountDownLatch completed = new CountDownLatch(1);

        @KafkaListener(topics = "inventory.commands", groupId = "inventory-dlq-integration",
                containerFactory = "inventoryKafkaListenerContainerFactory")
        void consume(String value) {
            if (attempts.incrementAndGet() <= 2) {
                throw new IllegalStateException("temporary inventory failure");
            }
            completed.countDown();
            throw new IllegalStateException("permanent inventory failure");
        }
    }
}
