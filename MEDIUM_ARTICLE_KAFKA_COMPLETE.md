# Complete Guide: Apache Kafka with Spring Boot — From Basics to Advanced

*A hands-on guide covering Kafka Producer/Consumer, Error Handling with Retry & DLT, and Schema Evolution with Avro & Schema Registry*

![Kafka Banner](https://kafka.apache.org/images/apache-kafka.png)

---

## 📖 What You'll Learn

In this comprehensive guide, we'll build a production-ready Kafka messaging system with:

- ✅ **Kafka Producer & Consumer** with Spring Boot
- ✅ **Error Handling** with Retry mechanism and Dead Letter Topic (DLT)
- ✅ **Schema Evolution** with Apache Avro and Schema Registry
- ✅ **KRaft Mode** — No Zookeeper needed (Kafka 3.x+)

By the end, you'll have **four fully functional Spring Boot applications** demonstrating real-world Kafka patterns.

---

## 🏗️ Architecture Overview

### Basic Pub/Sub Architecture

```
┌─────────────────┐       ┌─────────────────┐       ┌─────────────────┐
│   REST Client   │──────▶│    Producer     │──────▶│   Kafka Broker  │
│   (API Call)    │       │   (Port 9191)   │       │  (Port 9092)    │
└─────────────────┘       └─────────────────┘       └────────┬────────┘
                                                             │
                          ┌─────────────────┐                │
                          │    Consumer     │◀───────────────┘
                          │   (Port 9292)   │
                          └─────────────────┘
```

### Architecture with Retry & DLT

```
Producer ──▶ Topic ──▶ Consumer
                          │
                          ▼
                    ┌─────────────┐
                    │  Process    │
                    │  Message    │
                    └──────┬──────┘
                           │
            ┌──────────────┴──────────────┐
            │                             │
            ▼                             ▼
      ┌─────────┐                  ┌─────────────┐
      │ SUCCESS │                  │   FAILED    │
      └─────────┘                  └──────┬──────┘
                                          │
                                          ▼
                                   ┌─────────────┐
                                   │ Retry 1..N  │
                                   │ with backoff│
                                   └──────┬──────┘
                                          │
                           ┌──────────────┴──────────────┐
                           │                             │
                           ▼                             ▼
                    ┌─────────────┐            ┌────────────────┐
                    │  SUCCESS    │            │  DLT Topic     │
                    └─────────────┘            │ (Dead Letter)  │
                                               └────────────────┘
```

### Architecture with Avro & Schema Registry

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    AVRO + SCHEMA REGISTRY FLOW                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                         ┌─────────────────────┐                             │
│                         │  SCHEMA REGISTRY    │                             │
│                         │   (Port 8081)       │                             │
│                         │                     │                             │
│                         │  employee-v1        │                             │
│                         │  employee-v2        │                             │
│                         └──────────┬──────────┘                             │
│                                    │                                         │
│              ┌─────────────────────┼─────────────────────┐                  │
│              │                     │                     │                   │
│              ▼                     │                     ▼                   │
│   ┌─────────────────────┐          │          ┌─────────────────────┐       │
│   │     PRODUCER        │          │          │     CONSUMER        │       │
│   │                     │          │          │                     │       │
│   │ 1. Create Employee  │          │          │ 4. Fetch schema     │       │
│   │ 2. Serialize (Avro) │          │          │ 5. Deserialize      │       │
│   │ 3. Register schema ─┼──────────┘          │ 6. Get Employee     │       │
│   └──────────┬──────────┘                     └──────────▲──────────┘       │
│              │                                           │                   │
│              │         ┌─────────────────────┐          │                   │
│              └────────▶│   KAFKA BROKER      │──────────┘                   │
│                        │   (binary data)     │                              │
│                        └─────────────────────┘                              │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Projects We'll Build

| Project | Port | Description |
|---------|------|-------------|
| `springboot-kafka-producer` | 9191 | JSON Producer |
| `springboot-kafka-consumer` | 9292 | JSON Consumer + Retry + DLT |
| `springboot-kafka-avro-producer` | 9393 | Avro Producer + Schema Registry |
| `springboot-kafka-avro-consumer` | 9494 | Avro Consumer + Schema Registry |

---

# Part 1: Basic Producer & Consumer

## Producer Configuration

```java
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return props;
    }

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

## Consumer Configuration

```java
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        return props;
    }

    @Bean
    public ConsumerFactory<String, Customer> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Customer> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Customer> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);  // Match partition count
        return factory;
    }
}
```

## Publishing Messages

```java
@Service
public class KafkaMessagePublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendCustomer(Customer customer) {
        kafkaTemplate.send("my-topic", customer);
    }

    // Send to specific partition
    public void sendToPartition(Customer customer, int partition) {
        kafkaTemplate.send("my-topic", partition, null, customer);
    }
}
```

## Consuming Messages

```java
@Service
public class KafkaMessageConsumer {

    @KafkaListener(
            topics = "my-topic",
            groupId = "my-consumer-group",
            concurrency = "3"
    )
    public void consumeCustomer(ConsumerRecord<String, Customer> record) {
        Customer customer = record.value();
        log.info("Received: Partition={}, Offset={}, Customer={}", 
                record.partition(), record.offset(), customer);
        processCustomer(customer);
    }
}
```

---

# Part 2: Error Handling with Retry & Dead Letter Topic (DLT)

## The Problem

In production, message processing can fail due to:
- **Transient failures**: Database timeout, network issues
- **Permanent failures**: Invalid data, business rule violations

Without proper handling, failed messages are **lost forever**. This is unacceptable for critical business data.

## The Solution: @RetryableTopic + @DltHandler

Spring Kafka provides simple annotations for automatic retry and DLT handling:

```java
@Service
public class KafkaMessageConsumer {

    /**
     * @RetryableTopic - Automatic retry with exponential backoff
     * 
     * attempts = 4: Total 4 attempts (1 initial + 3 retries)
     * backoff: 1s → 2s → 4s (exponential)
     * dltTopicSuffix: Failed messages go to "my-topic-dlt"
     */
    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
            dltTopicSuffix = "-dlt",
            include = {RuntimeException.class}  // Only retry for these exceptions
    )
    @KafkaListener(topics = "my-topic", groupId = "my-consumer-group")
    public void consumeCustomer(ConsumerRecord<String, Customer> record) {
        Customer customer = record.value();
        processCustomer(customer);  // May throw exception
    }

    /**
     * @DltHandler - Handle messages that failed all retries
     * 
     * This method is called automatically when message exhausts all retries
     */
    @DltHandler
    public void handleDlt(ConsumerRecord<String, Customer> record,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMessage) {
        log.error("DLT Handler - Topic: {}, Value: {}, Error: {}", 
                topic, record.value(), errorMessage);
        
        // Recovery actions:
        // - Save to database for manual review
        // - Send alert (Slack, PagerDuty)
        // - Forward to another system
    }
}
```

## Include vs Exclude Exceptions

Not all exceptions should be retried:

```java
// INCLUDE: Only retry for these exceptions (whitelist)
@RetryableTopic(
    include = {
        RuntimeException.class,      // Retry
        DatabaseException.class      // Retry
    }
    // ValidationException → Goes directly to DLT
)

// EXCLUDE: Retry all EXCEPT these (blacklist)
@RetryableTopic(
    exclude = {
        ValidationException.class,   // Don't retry - invalid data
        NullPointerException.class   // Don't retry - code bug
    }
    // All other exceptions → Retry
)
```

### Which Exceptions to Retry?

| Exception Type | Retry? | Reason |
|----------------|--------|--------|
| `RuntimeException` | ✅ Yes | General errors, often transient |
| `DatabaseException` | ✅ Yes | DB might be temporarily down |
| `TimeoutException` | ✅ Yes | Network latency |
| `ValidationException` | ❌ No | Data is invalid, retry won't help |
| `NullPointerException` | ❌ No | Code bug, needs fix |

## Retry Topics Created Automatically

When using `@RetryableTopic`, Spring Kafka creates:

```
my-topic           ← Main topic
my-topic-retry-0   ← Retry attempt 1 (after 1s)
my-topic-retry-1   ← Retry attempt 2 (after 2s)
my-topic-retry-2   ← Retry attempt 3 (after 4s)
my-topic-dlt       ← Dead Letter Topic (failures)
```

## Testing Retry & DLT

```bash
# Message that will SUCCEED
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 1, "name": "John", "email": "john@test.com"}'

# Message that will FAIL and go to DLT (name contains "FAIL")
curl -X POST http://localhost:9191/producer-app/publish/customer \
  -H "Content-Type: application/json" \
  -d '{"id": 2, "name": "FAIL_Customer", "email": "fail@test.com"}'
```

---

# Part 3: Schema Evolution with Avro & Schema Registry

## The Problem

Consider this scenario:

```
Version 1: Customer { id, name, email }
Version 2: Customer { id, name, email, phoneNumber }  ← New field!
```

With JSON serialization:
- Producer sends new format
- Consumer doesn't know about `phoneNumber`
- ❌ **Consumer breaks!**

**Solutions:**
1. ❌ Create new producer & consumer for each change → Not feasible
2. ✅ Use **Avro + Schema Registry** → Schema Evolution!

## What is Avro?

**Apache Avro** is a data serialization system that provides:
- **Schema definition** in JSON format
- **Binary encoding** (compact and fast)
- **Schema evolution** with compatibility rules

## What is Schema Registry?

**Schema Registry** is a service that:
- **Stores** all schema versions
- **Validates** schema compatibility
- **Provides** schemas to consumers

## Implementation

### 1. Define Avro Schema (employee.avsc)

```json
{
  "type": "record",
  "name": "Employee",
  "namespace": "com.kafkaPrac.kafka.avro",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "department", "type": "string"},
    {"name": "salary", "type": "double"},
    {
      "name": "phoneNumber",
      "type": ["null", "string"],
      "default": null
    }
  ]
}
```

### 2. Maven Configuration

```xml
<!-- Confluent Repository -->
<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>

<dependencies>
    <!-- Apache Avro -->
    <dependency>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro</artifactId>
        <version>1.11.3</version>
    </dependency>

    <!-- Kafka Avro Serializer -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>7.5.0</version>
    </dependency>
</dependencies>

<!-- Avro Maven Plugin - Generates Java classes -->
<plugin>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro-maven-plugin</artifactId>
    <version>1.11.3</version>
    <executions>
        <execution>
            <phase>generate-sources</phase>
            <goals><goal>schema</goal></goals>
            <configuration>
                <sourceDirectory>src/main/avro</sourceDirectory>
                <outputDirectory>src/main/java</outputDirectory>
            </configuration>
        </execution>
    </executions>
</plugin>
```

### 3. Producer Configuration (Avro)

```java
@Configuration
public class KafkaAvroProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        // Avro Serializer
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // Schema Registry URL
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // Auto-register new schemas
        props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
        
        return props;
    }
}
```

### 4. Consumer Configuration (Avro)

```java
@Configuration
public class KafkaAvroConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        
        // Avro Deserializer
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        
        // Schema Registry URL
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // Return typed class instead of GenericRecord
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        
        return props;
    }
}
```

### 5. application.yaml

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092

# Schema Registry URL
schema:
  registry:
    url: http://localhost:8081
```

## Schema Evolution Rules

| Type | Description | Allowed Changes |
|------|-------------|-----------------|
| **BACKWARD** | New consumer reads old data | Add optional fields |
| **FORWARD** | Old consumer reads new data | Remove optional fields |
| **FULL** | Both directions | Add/remove optional fields |

### Adding a Field (Backward Compatible)

```json
// Old schema
{"name": "email", "type": "string"}

// New schema - ADD optional field with default
{
  "name": "phoneNumber",
  "type": ["null", "string"],  // Union with null = optional
  "default": null              // Default value required!
}
```

✅ Old consumer can read new data (phoneNumber = null)
✅ New consumer can read old data (phoneNumber defaults to null)

## Docker Compose (KRaft Mode - No Zookeeper!)

```yaml
version: '3.8'

services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_LISTENERS: PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
```

## Verify Schema is Registered

```bash
# List all schemas
curl http://localhost:8081/subjects
# Output: ["employee-avro-topic-value"]

# Get latest schema
curl http://localhost:8081/subjects/employee-avro-topic-value/versions/latest

# Get all versions
curl http://localhost:8081/subjects/employee-avro-topic-value/versions
```

## Test Avro Producer

```bash
curl -X POST http://localhost:9393/avro-producer/employee \
  -H "Content-Type: application/json" \
  -d '{
    "id": 1,
    "name": "John Doe",
    "email": "john@company.com",
    "department": "Engineering",
    "salary": 75000.00,
    "phoneNumber": "+1-555-0123"
  }'
```

---

# Part 4: Quick Reference

## JSON vs Avro

| Aspect | JSON | Avro |
|--------|------|------|
| Schema | No schema | Schema required |
| Size | Larger | Smaller (binary) |
| Evolution | Manual | Automatic |
| Type Safety | Runtime | Compile-time |
| Use Case | Simple apps | Enterprise scale |

## Key Annotations

```java
// Retry & DLT
@RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000))
@DltHandler

// Kafka Listener
@KafkaListener(topics = "my-topic", groupId = "my-group", concurrency = "3")
```

## Required Configuration

```java
// JSON Producer
props.put(VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

// JSON Consumer
props.put(VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

// Avro Producer
props.put(VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
props.put(SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");

// Avro Consumer
props.put(VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
props.put(SPECIFIC_AVRO_READER_CONFIG, true);
```

---

## 🎯 Conclusion

In this guide, we built a complete Kafka messaging system with:

1. **Basic Producer/Consumer** with JSON serialization
2. **Error Handling** with `@RetryableTopic` and `@DltHandler`
3. **Schema Evolution** with Avro and Schema Registry
4. **KRaft Mode** without Zookeeper dependency

### Key Takeaways

✅ Use **Config Classes** over application.yaml for better control
✅ Use **@RetryableTopic** for automatic retry with exponential backoff
✅ Use **@DltHandler** to capture failed messages (no data loss!)
✅ Use **Avro + Schema Registry** for schema evolution
✅ Use **KRaft Mode** (Kafka 3.x+) — no Zookeeper needed!

---

## 📚 GitHub Repository

Find the complete source code on GitHub:
- `springboot-kafka-producer`
- `springboot-kafka-consumer`
- `springboot-kafka-avro-producer`
- `springboot-kafka-avro-consumer`

---

*If you found this guide helpful, give it a 👏 and follow for more Spring Boot tutorials!*

---

**Tags:** #kafka #springboot #java #microservices #avro #schemaregistry #dlt #retry
