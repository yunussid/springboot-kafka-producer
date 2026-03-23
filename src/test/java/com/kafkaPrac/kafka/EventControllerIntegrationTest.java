package com.kafkaPrac.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkaPrac.kafka.dto.Customer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Integration tests for EventController REST API endpoints using Testcontainers
 */
@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class EventControllerIntegrationTest {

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
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void testPublishMessage_Success() throws Exception {
        // Given
        String message = "Test message";

        // When & Then
        mockMvc.perform(post("/producer-app/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(message))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("Message published to topic")));
    }

    @Test
    void testPublishCustomer_Success() throws Exception {
        // Given
        Customer customer = new Customer();
        customer.setId(1);
        customer.setName("John Doe");
        customer.setEmail("john@example.com");
        customer.setContactNo("1234567890");

        // When & Then
        mockMvc.perform(post("/producer-app/publish/customer")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(customer)))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("Customer published to topic")));
    }

    @Test
    void testPublishCustomerToPartition_Success() throws Exception {
        // Given
        Customer customer = new Customer();
        customer.setId(2);
        customer.setName("Jane Doe");
        customer.setEmail("jane@example.com");
        customer.setContactNo("0987654321");

        int partition = 0;

        // When & Then
        mockMvc.perform(post("/producer-app/publish/customer/partition/" + partition)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(customer)))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("partition " + partition)));
    }

    @Test
    void testPublishCustomerWithKeyToPartition_Success() throws Exception {
        // Given
        Customer customer = new Customer();
        customer.setId(3);
        customer.setName("Bob Smith");
        customer.setEmail("bob@example.com");
        customer.setContactNo("1112223333");

        int partition = 1;
        String key = "customer-key-123";

        // When & Then
        mockMvc.perform(post("/producer-app/publish/customer/partition/" + partition + "/key/" + key)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(customer)))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString(key)))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("partition " + partition)));
    }

    @Test
    void testPublishOrderMessage_Success() throws Exception {
        // Given
        String message = "Order message";

        // When & Then
        mockMvc.perform(post("/producer-app/publish/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(message))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("order-topic")));
    }

    @Test
    void testPublishBulkMessages_Success() throws Exception {
        // Given
        String message = "BulkTest";

        // When & Then
        mockMvc.perform(get("/producer-app/publish/bulk/" + message))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("1000 messages published")));
    }
}
