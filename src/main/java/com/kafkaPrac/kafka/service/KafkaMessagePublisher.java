package com.kafkaPrac.kafka.service;

import com.kafkaPrac.kafka.dto.Customer;
import lombok.RequiredArgsConstructor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class KafkaMessagePublisher {

    private static final Logger log = LogManager.getLogger(KafkaMessagePublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.default}")
    private String defaultTopic;

    @Value("${app.kafka.topics.orders}")
    private String ordersTopic;

    /**
     * Publish message to the default topic (my-topic)
     */
    public void sendMessage(Object message) {
        sendMessageToTopic(defaultTopic, message);
    }

    /**
     * Publish Customer object to the default topic
     */
    public void sendCustomer(Customer customer) {
        log.info("Publishing customer to topic {}: {}", defaultTopic, customer);
        sendMessageToTopic(defaultTopic, customer);
    }

    /**
     * Publish Customer to a SPECIFIC PARTITION of the default topic
     * Use this when you need control over which partition receives the message
     *
     * @param customer The customer object to send
     * @param partition The partition number (0, 1, 2, etc.)
     */
    public void sendCustomerToPartition(Customer customer, int partition) {
        log.info("Publishing customer to topic {} partition {}: {}", defaultTopic, partition, customer);
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(defaultTopic, partition, null, customer);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish to partition {}: {}", partition, ex.getMessage());
            } else {
                log.info("Published to partition {} successfully. Offset: {}",
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    /**
     * Publish message with KEY to a specific partition
     * Messages with same key always go to same partition (useful for ordering)
     *
     * @param customer The customer object to send
     * @param key The message key (e.g., customerId)
     * @param partition The partition number
     */
    public void sendCustomerWithKeyToPartition(Customer customer, String key, int partition) {
        log.info("Publishing customer with key {} to partition {}: {}", key, partition, customer);
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(defaultTopic, partition, key, customer);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish: {}", ex.getMessage());
            } else {
                log.info("Published - Topic: {}, Partition: {}, Offset: {}, Key: {}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        key);
            }
        });
    }

    /**
     * Publish message to the orders topic (order-topic)
     */
    public void sendOrderMessage(Object message) {
        sendMessageToTopic(ordersTopic, message);
    }

    /**
     * Internal method - only sends to predefined topics
     */
    private void sendMessageToTopic(String topic, Object message) {
        log.info("Publishing message to topic {}: {}", topic, message);
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, message);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish message to topic {}: {}", topic, ex.getMessage());
            } else {
                log.info("Message published successfully to topic {}: {}", topic, message);
            }
        });
    }

    public String getDefaultTopic() {
        return defaultTopic;
    }

    public String getOrdersTopic() {
        return ordersTopic;
    }
}
