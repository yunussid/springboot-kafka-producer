package com.kafkaPrac.kafka.controller;

import com.kafkaPrac.kafka.dto.Customer;
import com.kafkaPrac.kafka.service.KafkaMessagePublisher;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
@RequiredArgsConstructor
public class EventController {

    private final KafkaMessagePublisher kafkaMessagePublisher;

    /**
     * Publish to default topic (my-topic)
     * POST /producer-app/publish
     */
    @PostMapping("/publish")
    public ResponseEntity<String> publishMessage(@RequestBody String message) {
        kafkaMessagePublisher.sendMessage(message);
        return ResponseEntity.ok("Message published to topic: " + kafkaMessagePublisher.getDefaultTopic());
    }

    /**
     * Publish Customer object to default topic
     * POST /producer-app/publish/customer
     */
    @PostMapping("/publish/customer")
    public ResponseEntity<String> publishCustomer(@RequestBody Customer customer) {
        kafkaMessagePublisher.sendCustomer(customer);
        return ResponseEntity.ok("Customer published to topic: " + kafkaMessagePublisher.getDefaultTopic());
    }

    /**
     * Publish Customer to a SPECIFIC PARTITION
     * POST /producer-app/publish/customer/partition/{partition}
     *
     * Example: POST /producer-app/publish/customer/partition/0
     * This sends the customer to partition 0 only
     */
    @PostMapping("/publish/customer/partition/{partition}")
    public ResponseEntity<String> publishCustomerToPartition(
            @RequestBody Customer customer,
            @PathVariable int partition) {
        kafkaMessagePublisher.sendCustomerToPartition(customer, partition);
        return ResponseEntity.ok("Customer published to partition " + partition +
                " of topic: " + kafkaMessagePublisher.getDefaultTopic());
    }

    /**
     * Publish Customer with KEY to a SPECIFIC PARTITION
     * POST /producer-app/publish/customer/partition/{partition}/key/{key}
     *
     * Example: POST /producer-app/publish/customer/partition/1/key/customer-123
     */
    @PostMapping("/publish/customer/partition/{partition}/key/{key}")
    public ResponseEntity<String> publishCustomerWithKeyToPartition(
            @RequestBody Customer customer,
            @PathVariable int partition,
            @PathVariable String key) {
        kafkaMessagePublisher.sendCustomerWithKeyToPartition(customer, key, partition);
        return ResponseEntity.ok("Customer with key '" + key + "' published to partition " + partition);
    }

    /**
     * Publish to orders topic (order-topic)
     * POST /producer-app/publish/orders
     */
    @PostMapping("/publish/orders")
    public ResponseEntity<String> publishOrderMessage(@RequestBody String message) {
        kafkaMessagePublisher.sendOrderMessage(message);
        return ResponseEntity.ok("Message published to topic: " + kafkaMessagePublisher.getOrdersTopic());
    }

    /**
     * Bulk publish to default topic (for testing)
     * GET /producer-app/publish/bulk/{message}
     */
    @GetMapping("/publish/bulk/{message}")
    public ResponseEntity<String> publishBulkMessages(@PathVariable String message) {
        try {
            for (int i = 0; i < 1000; i++) {
                kafkaMessagePublisher.sendMessage(message + " - " + i);
            }
            return ResponseEntity.ok("1000 messages published to topic: " + kafkaMessagePublisher.getDefaultTopic());
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body("Failed to publish message: " + e.getMessage());
        }
    }
}
