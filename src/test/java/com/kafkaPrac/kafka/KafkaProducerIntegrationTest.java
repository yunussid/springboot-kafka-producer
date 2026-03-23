package com.kafkaPrac.kafka;

import com.kafkaPrac.kafka.dto.Customer;
import com.kafkaPrac.kafka.service.KafkaMessagePublisher;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for Kafka Producer using Testcontainers
 * Spins up a real Kafka container for testing
 */
@SpringBootTest
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaProducerIntegrationTest {

    @Container
    static KafkaContainer kafkaContainer = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0")
    );

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("app.kafka.topics.default", () -> "my-topic");
        registry.add("app.kafka.topics.orders", () -> "order-topic");
    }

    @Autowired
    private KafkaMessagePublisher kafkaMessagePublisher;

    private Consumer<String, Customer> consumer;

    @BeforeAll
    void setUp() {
        // Create a consumer to verify messages
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        consumerProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Customer.class.getName());

        DefaultKafkaConsumerFactory<String, Customer> consumerFactory =
                new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        consumer.subscribe(Collections.singletonList("my-topic"));
    }

    @AfterAll
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void testSendCustomer_Success() {
        // Given
        Customer customer = new Customer();
        customer.setId(1);
        customer.setName("John Doe");
        customer.setEmail("john@example.com");
        customer.setContactNo("1234567890");

        // When
        kafkaMessagePublisher.sendCustomer(customer);

        // Then - verify message was sent by consuming it
        ConsumerRecords<String, Customer> records = consumer.poll(Duration.ofSeconds(10));

        assertThat(records.count()).isGreaterThan(0);

        ConsumerRecord<String, Customer> record = records.iterator().next();
        Customer receivedCustomer = record.value();

        assertThat(receivedCustomer.getId()).isEqualTo(1);
        assertThat(receivedCustomer.getName()).isEqualTo("John Doe");
        assertThat(receivedCustomer.getEmail()).isEqualTo("john@example.com");
    }

    @Test
    void testSendCustomerToPartition_Success() throws InterruptedException {
        // Given
        Customer customer = new Customer();
        customer.setId(2);
        customer.setName("Jane Doe");
        customer.setEmail("jane@example.com");
        customer.setContactNo("0987654321");

        int targetPartition = 0;

        // When
        kafkaMessagePublisher.sendCustomerToPartition(customer, targetPartition);

        // Wait for message to be sent
        Thread.sleep(1000);

        // Then
        ConsumerRecords<String, Customer> records = consumer.poll(Duration.ofSeconds(10));

        boolean foundMessage = false;
        for (ConsumerRecord<String, Customer> record : records) {
            if (record.value().getId() == 2) {
                foundMessage = true;
                assertThat(record.value().getName()).isEqualTo("Jane Doe");
                break;
            }
        }

        assertThat(foundMessage).isTrue();
    }

    @Test
    void testSendCustomerWithKey_Success() throws InterruptedException {
        // Given
        Customer customer = new Customer();
        customer.setId(3);
        customer.setName("Bob Smith");
        customer.setEmail("bob@example.com");
        customer.setContactNo("1112223333");

        String key = "customer-key-123";
        int partition = 0;

        // When
        kafkaMessagePublisher.sendCustomerWithKeyToPartition(customer, key, partition);

        // Wait for message to be sent
        Thread.sleep(1000);

        // Then
        ConsumerRecords<String, Customer> records = consumer.poll(Duration.ofSeconds(10));

        boolean foundWithCorrectKey = false;
        for (ConsumerRecord<String, Customer> record : records) {
            if (record.key() != null && record.key().equals(key)) {
                foundWithCorrectKey = true;
                assertThat(record.value().getName()).isEqualTo("Bob Smith");
                break;
            }
        }

        assertThat(foundWithCorrectKey).isTrue();
    }

    @Test
    void testSendMessage_Success() {
        // Given
        String message = "Test message";

        // When & Then - should not throw exception
        kafkaMessagePublisher.sendMessage(message);
    }
}
