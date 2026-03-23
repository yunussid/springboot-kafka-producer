---

Demystifying Apache Kafka 4.x: The Ultimate Guide to Event Streaming with KRaft and Spring Boot
If you are building modern, scalable microservices, you have probably heard the name "Kafka." But what exactly is it, and why has it become the backbone of high-throughput backend systems?
At its core, Apache Kafka is a distributed event streaming platform. That sounds like a lot of buzzwords, but the underlying concept is actually quite elegant. Let's break down why we need it, how it works, and how to build a production-ready implementation using Spring Boot.
🔴 The Problem: Why Do We Need Kafka?
Imagine you have Application A (a Booking Service) that needs to send data to Application B (a Payment Service).
In a traditional setup, App A sends data directly to App B via a REST API. But what happens if App B is temporarily unavailable, crashes, or is overwhelmed by a sudden spike in traffic? The data might be lost, or App A might crash trying to wait for a response.
Furthermore, as your architecture grows, point-to-point connections turn into an integration nightmare. You suddenly have to manage different data formats, varied connection protocols, and an exponential number of connections between dozens of microservices.
🟢 The Solution: The "Letterbox" Approach
Kafka steps in to solve this by acting as a highly reliable intermediate Message Broker.
Instead of App A talking directly to App B, App A drops a message into Kafka (the letterbox). App B can then pick up that message whenever it is ready and available. This completely decouples your applications, ensuring no data is lost and systems can scale independently.
⚙️ How Does It Work? The Pub/Sub Model
Kafka operates on a Publisher-Subscriber (Pub/Sub) model:
Publishers push messages into the message broker.

Subscribers listen to that message broker and pull the messages they care about.

---

🏗️ Core Concepts of Kafka (The Glossary)
To truly understand Kafka, you need to know the terminology. Here is the anatomy of a Kafka ecosystem:
1. Producer & Consumer
   Producer: The application that creates and sends (publishes) messages to Kafka.

Consumer: The application that reads (consumes) messages from Kafka.

2. Broker & Cluster
   Broker: A single Kafka server. It receives messages from Producers, stores them on disk, and serves them to Consumers.

Cluster: A group of multiple Brokers working together to ensure high availability and fault tolerance.

3. Topics
   Think of a Topic like a table in a relational database. It is a category to which messages are published. For example, you might have one topic for booking-events and another for payment-events.
4. Partitions
   What happens if a Producer publishes millions of messages per second? A single Broker or Topic would become a bottleneck. To solve this, Kafka breaks a Topic down into multiple Partitions distributed across different Brokers. Each partition is an ordered, immutable sequence of messages.
5. Replicas
   Replicas are copies of partitions stored on different brokers for fault tolerance.
   replicas(1): Only 1 copy. No fault tolerance. ❌

replicas(2): 2 copies. Survives 1 broker failure. ✅

replicas(3): 3 copies. Survives 2 broker failures. (Industry standard). ✅✅

6. Offsets
   When messages flow into a partition, they are assigned a sequential ID number called an Offset. The Offset acts as a bookmark. It tracks exactly which messages a Consumer has already processed.
7. Consumer Groups
   A group-id organizes consumers to work as a team.
   Same group-id (Load Balancing): Messages are split among the consumers in the group.

Different group-id (Broadcasting): Each group gets ALL the messages independently.

8. Zookeeper (The Legacy Way)
   Historically, Kafka needed a separate manager called Zookeeper. It acted as the coordinator, tracking the status of all Kafka nodes and managing metadata. Managing two separate systems was notoriously complex.
9. KRaft (Kafka Raft) - The Modern Way
   As of Kafka 4.0, Zookeeper has been completely removed. Kafka introduced KRaft - an inbuilt consensus protocol.
   Simpler Operations: You just run Kafka.

Insane Scalability: KRaft allows Kafka to effortlessly scale to millions of partitions.

Lightning-Fast Recovery: Failover times during a server crash dropped from minutes to mere milliseconds.

10. Avro & Schema Registry (Enterprise Standard)
    While JSON is great for starting out, large enterprises often use Avro serialization. It is binary (smaller/faster) and requires a "Schema." If a Producer tries to send data that doesn't match the schema, Kafka rejects it, preventing data pollution.

---

🛠️ Getting Your Hands Dirty: Setting Up Kafka 4.x (KRaft Mode)
Let's spin up a modern Kafka broker using KRaft mode via Docker.
docker-compose.yml:
YAML
version: '3.8'
services:
kafka:
image: apache/kafka:latest
container_name: kafka
ports:
- "9092:9092"
- "9093:9093"
environment:
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
volumes:
- kafka_data:/var/lib/kafka/data
volumes:
kafka_data:

Start it up: docker-compose up -d

Access the shell: docker exec -it kafka /bin/sh

Create a Topic: /opt/kafka/bin/kafka-topics.sh --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

---

🚀 Leveling Up: Spring Boot, Serialization & Custom Objects
CLI tools are great for debugging, but in the real world, microservices communicate programmatically.
Before coding, we must understand two vital concepts:
1. What is a Bootstrap Server?
   The Bootstrap Server is the initial connection point to a Kafka cluster. Think of it as the "entry door." Your app connects here first, and Kafka automatically provides metadata about all other brokers.
   Development: localhost:9092
   Production: broker1:9092,broker2:9093 (Multiple for high availability).

2. What is Serialization?
   Kafka only understands bytes.
   Serialization: Converting a Java object (like Customer) → Bytes (to send to Kafka).
   Deserialization: Converting Bytes → Java object (when reading from Kafka).

We will use JsonSerializer to send our custom objects.
3. Best Practice: Config Class vs. application.yaml
   While you can configure serializers inside application.yaml, the industry standard is using Java Configuration Classes.
   Aspectapplication.yaml@Configuration Class (Recommended)Type Safety❌ Strings only✅ Compile-time checksIDE Support❌ No autocomplete✅ Full autocompleteRefactoring❌ Manual updates✅ Automatic refactoringTesting❌ Harder✅ Easy to mock

---

🍃 Building the Production-Ready Producer
Let's build a Spring Boot app that sends a custom Customer object.
Step 1: The DTO
Java
public class Customer {
private int id;
private String name;
private String email;
private String contactNo;
// Getters & Setters
}
Step 2: The Producer Config (KafkaProducerConfig.java)
Java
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
The Flow: producerConfigs() (Settings) → producerFactory() (Creates instances) → kafkaTemplate() (High-level API used in services).

Step 3: Advanced Partition Routing (The Publisher Service)
By default, Kafka uses Round-Robin. But we can manually control exactly where our messages go:
Java
@Service
public class KafkaMessagePublisher {
private final KafkaTemplate<String, Object> kafkaTemplate;
// 1. Kafka decides partition (Round Robin)
public void sendCustomer(Customer customer) {
kafkaTemplate.send("my-topic", customer);
}
// 2. YOU specify the exact partition
public void sendCustomerToPartition(Customer customer, int partition) {
kafkaTemplate.send("my-topic", partition, null, customer);
}
// 3. Partition based on a Key Hash
public void sendCustomerWithKeyToPartition(Customer customer, String key, int partition) {
kafkaTemplate.send("my-topic", partition, key, customer);
}
}

---

📥 Building the Production-Ready Consumer
Step 1: The Consumer Config (KafkaConsumerConfig.java)
Security is crucial. We must define TRUSTED_PACKAGES to prevent malicious deserialization attacks.
Java
@Configuration
public class KafkaConsumerConfig {
@Value("${spring.kafka.bootstrap-servers}")
private String bootstrapServers;
@Value("${app.kafka.consumer.group-id}")
private String groupId;
@Bean
public Map<String, Object> consumerConfigs() {
Map<String, Object> props = new HashMap<>();
props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
props.put(JsonDeserializer.TRUSTED_PACKAGES, "*"); // Use specific packages in Prod!
props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Customer.class.getName());
return props;
}
@Bean
public ConsumerFactory<String, Customer> consumerFactory() {
return new DefaultKafkaConsumerFactory<>(consumerConfigs());
}
@Bean
public ConcurrentKafkaListenerContainerFactory<String, Customer> kafkaListenerContainerFactory() {
ConcurrentKafkaListenerContainerFactory<String, Customer> factory = new ConcurrentKafkaListenerContainerFactory<>();
factory.setConsumerFactory(consumerFactory());
factory.setConcurrency(3); // Match partition count!
return factory;
}
}
🏭 Understanding Concurrency & The Factory Pattern
The ConcurrentKafkaListenerContainerFactory wraps your @KafkaListener methods and manages threads.
Why did we set Concurrency = 3?
If my-topic has 3 partitions:
Concurrency = 1: One thread processes ALL 3 partitions (Slow).

Concurrency = 3: Three threads, one per partition (Maximum speed).

Concurrency = 5: Five threads, but 2 sit entirely idle (Wastes memory).

Rule: concurrency should always be ≤ number of partitions.

Step 2: Consuming Specific Partitions & Metadata
You can bypass standard consumer groups and lock a listener to a specific partition using @TopicPartition. Additionally, using ConsumerRecord allows you to extract valuable metadata like offsets and headers.
Java
@Service
public class KafkaMessageConsumer {
// 1. Standard Listener with full Metadata extraction
@KafkaListener(topics = "my-topic", groupId = "my-consumer-group", concurrency = "3")
public void consumeAll(ConsumerRecord<String, Customer> record) {
log.info("Partition: {}, Offset: {}, Value: {}", record.partition(), record.offset(), record.value().getName());
}
// 2. Manual Assignment: Listen ONLY to Partition 0
@KafkaListener(
topicPartitions = @TopicPartition(topic = "my-topic", partitions = {"0"}),
groupId = "partition-0-group"
)
public void consumeFromPartition0(ConsumerRecord<String, Customer> record) {
log.info("[PARTITION-0] Offset: {}, Value: {}", record.offset(), record.value());
}
}
(Alternatively, you can extract metadata using Spring's @Header annotations like @Header(KafkaHeaders.RECEIVED_PARTITION) int partition).

---

🧪 Bulletproof Integration Testing
You don't want your CI/CD pipeline failing because Docker isn't running. We use Embedded Kafka to spin up an in-memory broker specifically for testing.
Java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"my-topic"})
@TestPropertySource(properties = {
"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
"app.kafka.topics.default=my-topic",
"app.kafka.consumer.group-id=test-consumer-group"
})
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaConsumerIntegrationTest {
@Autowired
private EmbeddedKafkaBroker embeddedKafkaBroker;
@SpyBean
private KafkaMessageConsumer kafkaMessageConsumer;
private Producer<String, Customer> producer;
@BeforeAll
void setUp() {
Map<String, Object> props = KafkaTestUtils.producerProps(embeddedKafkaBroker);
props.put("value.serializer", JsonSerializer.class);
producer = new DefaultKafkaProducerFactory<String, Customer>(props).createProducer();
}
@Test
void testConsumeCustomer_Success() throws InterruptedException {
// Given
Customer customer = new Customer(1, "John Doe", "john@test.com", "123");
// When
producer.send(new ProducerRecord<>("my-topic", customer));
producer.flush();
// Then
Thread.sleep(2000);
verify(kafkaMessageConsumer, atLeastOnce()).consumeAll(any());
}
}

---

## 🔥 Error Handling, Retry & Dead Letter Topic (DLT)

### The Problem: What Happens When Processing Fails?

In production, message processing can fail for many reasons:

| Failure Type | Examples | Should Retry? |
|--------------|----------|---------------|
| **Transient Failures** | Database timeout, network glitch, service temporarily down | ✅ Yes - will likely succeed later |
| **Permanent Failures** | Invalid data, business rule violation, malformed message | ❌ No - retry won't help |

Without proper error handling, what happens to failed messages? They are **lost forever**. In critical business systems (payments, orders, bookings), this is catastrophic.

### The Solution: Retry Mechanism + Dead Letter Topic (DLT)

The architecture follows a simple but powerful pattern:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    ERROR HANDLING ARCHITECTURE                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   Producer ──▶ Main Topic ──▶ Consumer                                      │
│                                   │                                          │
│                                   ▼                                          │
│                            ┌─────────────┐                                  │
│                            │  Process    │                                  │
│                            │  Message    │                                  │
│                            └──────┬──────┘                                  │
│                                   │                                          │
│                    ┌──────────────┴──────────────┐                          │
│                    │                             │                           │
│                    ▼                             ▼                           │
│              ┌─────────┐                  ┌─────────────┐                   │
│              │ SUCCESS │                  │   FAILED    │                   │
│              │  Done!  │                  │             │                   │
│              └─────────┘                  └──────┬──────┘                   │
│                                                  │                           │
│                                                  ▼                           │
│                                    ┌─────────────────────────┐              │
│                                    │   RETRY WITH BACKOFF    │              │
│                                    │                         │              │
│                                    │  Attempt 1: Wait 1s     │              │
│                                    │  Attempt 2: Wait 2s     │              │
│                                    │  Attempt 3: Wait 4s     │              │
│                                    │  Attempt 4: Wait 8s     │              │
│                                    └───────────┬─────────────┘              │
│                                                │                             │
│                         ┌──────────────────────┴──────────────────────┐     │
│                         │                                             │      │
│                         ▼                                             ▼      │
│                   ┌─────────────┐                          ┌────────────────┐│
│                   │  SUCCESS    │                          │ ALL RETRIES    ││
│                   │   Done!     │                          │ EXHAUSTED      ││
│                   └─────────────┘                          └───────┬────────┘│
│                                                                    │         │
│                                                                    ▼         │
│                                                     ┌────────────────────┐  │
│                                                     │  DEAD LETTER TOPIC │  │
│                                                     │    (my-topic-dlt)  │  │
│                                                     │                    │  │
│                                                     │  • Log for debug   │  │
│                                                     │  • Alert ops team  │  │
│                                                     │  • Manual review   │  │
│                                                     │  • Reprocess later │  │
│                                                     └────────────────────┘  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Understanding the Flow

1. **Message Arrives**: Consumer receives message from main topic
2. **Processing Attempt**: Consumer tries to process the message
3. **Success Path**: If successful, message is committed and done
4. **Failure Path**: If exception is thrown, retry mechanism kicks in
5. **Exponential Backoff**: Each retry waits longer (1s → 2s → 4s → 8s)
6. **DLT as Safety Net**: After all retries exhausted, message goes to Dead Letter Topic

### Why Exponential Backoff?

Imagine a database goes down. If you retry immediately 1000 times per second, you:
- Overwhelm the recovering database
- Waste CPU cycles
- Create a "retry storm"

Exponential backoff solves this elegantly:
```
Attempt 1: Wait 1 second    (Quick check if it was a blip)
Attempt 2: Wait 2 seconds   (Give it time to recover)
Attempt 3: Wait 4 seconds   (More breathing room)
Attempt 4: Wait 8 seconds   (Final attempt with patience)
```

### The Dead Letter Topic (DLT)

The DLT is your **safety net**. It ensures **zero data loss**. Every message that cannot be processed ends up here, where you can:

| Use Case | Implementation |
|----------|----------------|
| **Monitoring** | Dashboard showing failed messages count |
| **Alerting** | PagerDuty/Slack notification when DLT receives messages |
| **Debugging** | Full message payload + exception stacktrace stored |
| **Reprocessing** | Fix the bug, then replay messages from DLT |
| **Analytics** | Track failure patterns over time |

### Topics Created Automatically

When using Spring Kafka's retry mechanism, these topics are auto-created:

```
my-topic             ← Main topic (your original messages)
my-topic-retry-0     ← First retry attempt
my-topic-retry-1     ← Second retry attempt  
my-topic-retry-2     ← Third retry attempt
my-topic-dlt         ← Dead Letter Topic (final destination for failures)
```

### Implementation with Spring Kafka

Spring Kafka provides elegant annotations that handle all this complexity:

**@RetryableTopic** - Configures retry behavior
**@DltHandler** - Processes messages that land in DLT

```java
@Service
public class KafkaMessageConsumer {

    @RetryableTopic(
        attempts = "4",                              // Total attempts (1 + 3 retries)
        backoff = @Backoff(
            delay = 1000,                            // Initial delay: 1 second
            multiplier = 2.0,                        // Double each time
            maxDelay = 10000                         // Cap at 10 seconds
        ),
        dltTopicSuffix = "-dlt",                     // DLT naming convention
        include = {RuntimeException.class}           // Only retry for these exceptions
    )
    @KafkaListener(topics = "my-topic", groupId = "my-consumer-group")
    public void consume(ConsumerRecord<String, Customer> record) {
        Customer customer = record.value();
        processCustomer(customer);  // May throw exception → triggers retry
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, Customer> record,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String error) {
        log.error("DLT Received - Value: {}, Error: {}", record.value(), error);
        // Alert team, save to database, etc.
    }
}
```

### Include vs Exclude: Smart Exception Filtering

Not all exceptions should trigger retries. Spring Kafka lets you be precise:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     INCLUDE vs EXCLUDE EXCEPTIONS                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  INCLUDE (Whitelist)                   EXCLUDE (Blacklist)                  │
│  "Only retry for these"                "Retry everything EXCEPT these"      │
│                                                                              │
│  include = {                           exclude = {                          │
│    RuntimeException.class,  → RETRY      ValidationException.class, → DLT   │
│    DatabaseException.class  → RETRY      NullPointerException.class → DLT   │
│  }                                     }                                     │
│  ValidationException        → DLT      RuntimeException            → RETRY  │
│  NullPointerException       → DLT      DatabaseException           → RETRY  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Rule of Thumb:**
- **Retry**: Transient errors (timeouts, connection refused, service unavailable)
- **Don't Retry**: Permanent errors (validation failures, null pointers, invalid data)

---

## 📦 Schema Evolution with Avro & Schema Registry

### The Problem: Breaking Changes in Data Structures

Consider this real-world scenario:

**Week 1**: Your Employee service publishes:
```json
{ "id": 1, "name": "John", "email": "john@company.com" }
```

**Week 4**: Product team wants a new field:
```json
{ "id": 1, "name": "John", "email": "john@company.com", "department": "Engineering" }
```

**The Disaster**: You update the Producer to send the new field. But the Consumer doesn't know about `department`. What happens?

| Scenario | Outcome |
|----------|---------|
| **JSON Serialization** | Consumer might crash, or silently ignore new field, or throw deserialization exception |
| **Tight Coupling** | You must deploy Consumer update BEFORE Producer update |
| **Multiple Consumers** | If 10 services consume this topic, ALL 10 must be updated simultaneously |

This is called **Schema Coupling Hell**. It destroys the decoupling benefits Kafka provides.

### The Solution: Avro Schema + Schema Registry

Apache Avro is a data serialization system that provides:

1. **Schema Definition**: A contract between Producer and Consumer
2. **Binary Encoding**: Smaller and faster than JSON
3. **Schema Evolution**: Add/remove fields WITHOUT breaking consumers

Schema Registry is a service that:

1. **Stores** all versions of schemas
2. **Validates** compatibility when schemas change
3. **Provides** schemas to consumers for deserialization

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                  AVRO + SCHEMA REGISTRY ARCHITECTURE                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│                         ┌─────────────────────────┐                         │
│                         │    SCHEMA REGISTRY      │                         │
│                         │      (Port 8081)        │                         │
│                         │                         │                         │
│                         │  ┌─────────────────┐   │                         │
│                         │  │ employee-v1     │   │                         │
│                         │  │ employee-v2     │   │                         │
│                         │  │ employee-v3     │   │                         │
│                         │  └─────────────────┘   │                         │
│                         └───────────┬───────────┘                          │
│                                     │                                        │
│                    ┌────────────────┼────────────────┐                      │
│                    │                │                │                       │
│                    ▼                │                ▼                       │
│         ┌──────────────────┐        │      ┌──────────────────┐             │
│         │    PRODUCER      │        │      │    CONSUMER      │             │
│         │                  │        │      │                  │             │
│         │ 1. Create object │        │      │ 4. Read binary   │             │
│         │ 2. Serialize     │        │      │ 5. Fetch schema  │             │
│         │    to Avro       │        │      │ 6. Deserialize   │             │
│         │ 3. Register      │────────┘      │    to object     │             │
│         │    schema        │               │                  │             │
│         └────────┬─────────┘               └────────▲─────────┘             │
│                  │                                  │                        │
│                  │      ┌──────────────────┐       │                        │
│                  └─────▶│   KAFKA BROKER   │───────┘                        │
│                         │    (Port 9092)   │                                │
│                         │                  │                                │
│                         │  Binary Data     │                                │
│                         │  (No field names)│                                │
│                         └──────────────────┘                                │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### The Complete Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AVRO SERIALIZATION FLOW                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  STEP 1: DEFINE SCHEMA (employee.avsc)                                      │
│  ────────────────────────────────────                                       │
│  {                                                                           │
│    "type": "record",                                                         │
│    "name": "Employee",                                                       │
│    "namespace": "com.company.avro",                                         │
│    "fields": [                                                               │
│      {"name": "id", "type": "int"},                                         │
│      {"name": "name", "type": "string"},                                    │
│      {"name": "email", "type": "string"},                                   │
│      {"name": "department", "type": ["null", "string"], "default": null}   │
│    ]                       ▲                                                 │
│  }                         │                                                 │
│                            └── Union type with null = OPTIONAL field        │
│                                                                              │
│  STEP 2: GENERATE JAVA CLASS (Maven Plugin)                                 │
│  ────────────────────────────────────────────                               │
│  employee.avsc ──▶ avro-maven-plugin ──▶ Employee.java                      │
│                                                                              │
│  STEP 3: PRODUCER FLOW                                                       │
│  ────────────────────                                                        │
│  Employee object                                                             │
│       │                                                                      │
│       ▼                                                                      │
│  KafkaAvroSerializer                                                         │
│       │                                                                      │
│       ├──▶ Schema Registry (Register schema, get ID)                        │
│       │         │                                                            │
│       │         ▼                                                            │
│       │    Returns Schema ID: 1                                              │
│       │                                                                      │
│       ▼                                                                      │
│  Binary Data: [Schema ID: 1][Avro Bytes]                                    │
│       │                                                                      │
│       ▼                                                                      │
│  Kafka Broker (stores compact binary)                                        │
│                                                                              │
│  STEP 4: CONSUMER FLOW                                                       │
│  ────────────────────                                                        │
│  Kafka Broker                                                                │
│       │                                                                      │
│       ▼                                                                      │
│  Binary Data: [Schema ID: 1][Avro Bytes]                                    │
│       │                                                                      │
│       ▼                                                                      │
│  KafkaAvroDeserializer                                                       │
│       │                                                                      │
│       ├──▶ Schema Registry (Fetch schema by ID: 1)                          │
│       │         │                                                            │
│       │         ▼                                                            │
│       │    Returns Employee schema                                           │
│       │                                                                      │
│       ▼                                                                      │
│  Employee.java object                                                        │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Schema Evolution: The Magic

The real power is handling changes gracefully:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SCHEMA EVOLUTION                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  VERSION 1 (Original):                                                       │
│  ─────────────────────                                                       │
│  {                                                                           │
│    "fields": [                                                               │
│      {"name": "id", "type": "int"},                                         │
│      {"name": "name", "type": "string"},                                    │
│      {"name": "email", "type": "string"}                                    │
│    ]                                                                         │
│  }                                                                           │
│                                                                              │
│  VERSION 2 (Add optional field - BACKWARD COMPATIBLE ✅):                   │
│  ─────────────────────────────────────────────────────────                  │
│  {                                                                           │
│    "fields": [                                                               │
│      {"name": "id", "type": "int"},                                         │
│      {"name": "name", "type": "string"},                                    │
│      {"name": "email", "type": "string"},                                   │
│      {"name": "department", "type": ["null", "string"], "default": null}   │
│    ]                        ▲                            ▲                   │
│  }                          │                            │                   │
│                             │                            │                   │
│                    Union with null              Default value required       │
│                    makes it optional            for backward compatibility   │
│                                                                              │
│  WHAT HAPPENS:                                                               │
│  ─────────────                                                               │
│  • Old Consumer (V1 schema) reads new data → department is IGNORED ✅       │
│  • New Consumer (V2 schema) reads old data → department is NULL ✅          │
│  • NO DEPLOYMENT COORDINATION REQUIRED!                                      │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Compatibility Types

Schema Registry enforces rules when you try to register a new schema version:

| Compatibility | Description | Safe Changes |
|---------------|-------------|--------------|
| **BACKWARD** | New schema can read old data | Add optional fields with defaults |
| **FORWARD** | Old schema can read new data | Remove optional fields |
| **FULL** | Both directions work | Add/remove optional fields only |
| **NONE** | No validation | Any change (dangerous!) |

**Industry Standard**: BACKWARD compatibility (default in Schema Registry)

### Why Binary is Better Than JSON

| Aspect | JSON | Avro Binary |
|--------|------|-------------|
| **Size** | `{"name":"John","email":"john@co.com"}` = 42 bytes | `John john@co.com` = 16 bytes |
| **Field Names** | Sent with every message | Stored once in schema |
| **Parsing** | Text parsing (slow) | Binary decoding (fast) |
| **Validation** | None - you can send anything | Schema enforced |
| **Evolution** | Manual handling | Automatic compatibility |

### Infrastructure Requirements

Unlike JSON serialization, Avro requires Schema Registry:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    INFRASTRUCTURE COMPARISON                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  JSON SERIALIZATION:                    AVRO SERIALIZATION:                 │
│  ───────────────────                    ────────────────────                │
│                                                                              │
│  ┌─────────────────┐                    ┌─────────────────┐                 │
│  │  Kafka Broker   │                    │  Kafka Broker   │                 │
│  │   (Port 9092)   │                    │   (Port 9092)   │                 │
│  └─────────────────┘                    └─────────────────┘                 │
│                                                  │                           │
│        That's it!                                │                           │
│                                         ┌───────▼───────┐                   │
│                                         │Schema Registry│                   │
│                                         │  (Port 8081)  │                   │
│                                         └───────────────┘                   │
│                                                                              │
│  application.yaml:                      application.yaml:                   │
│  ─────────────────                      ─────────────────                   │
│  spring:                                spring:                             │
│    kafka:                                 kafka:                            │
│      bootstrap-servers:                     bootstrap-servers:              │
│        localhost:9092                         localhost:9092                │
│                                                                              │
│                                         schema:                             │
│                                           registry:                         │
│                                             url: http://localhost:8081      │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Complete Implementation Guide

Now let's see how to implement Avro with Schema Registry in Spring Boot step by step.

---

#### Step 1: Maven Dependencies (pom.xml)

First, add the required dependencies and the Avro Maven plugin to generate Java classes:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
        <relativePath/>
    </parent>

    <groupId>com.kafkaPrac</groupId>
    <artifactId>springboot-kafka-avro-producer</artifactId>
    <version>0.0.1-SNAPSHOT</version>

    <properties>
        <java.version>17</java.version>
        <avro.version>1.11.3</avro.version>
        <confluent.version>7.5.0</confluent.version>
    </properties>

    <!-- IMPORTANT: Confluent Repository for Schema Registry dependencies -->
    <repositories>
        <repository>
            <id>confluent</id>
            <url>https://packages.confluent.io/maven/</url>
        </repository>
    </repositories>

    <dependencies>
        <!-- Spring Boot Starter Web -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <!-- Spring Kafka -->
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>

        <!-- Apache Avro - Core Avro library -->
        <dependency>
            <groupId>org.apache.avro</groupId>
            <artifactId>avro</artifactId>
            <version>${avro.version}</version>
        </dependency>

        <!-- Confluent Kafka Avro Serializer - For producer -->
        <dependency>
            <groupId>io.confluent</groupId>
            <artifactId>kafka-avro-serializer</artifactId>
            <version>${confluent.version}</version>
        </dependency>

        <!-- Confluent Schema Registry Client -->
        <dependency>
            <groupId>io.confluent</groupId>
            <artifactId>kafka-schema-registry-client</artifactId>
            <version>${confluent.version}</version>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <!-- Avro Maven Plugin - Generates Java classes from .avsc files -->
            <plugin>
                <groupId>org.apache.avro</groupId>
                <artifactId>avro-maven-plugin</artifactId>
                <version>${avro.version}</version>
                <executions>
                    <execution>
                        <phase>generate-sources</phase>
                        <goals>
                            <goal>schema</goal>
                        </goals>
                        <configuration>
                            <!-- Location of .avsc schema files -->
                            <sourceDirectory>${project.basedir}/src/main/avro</sourceDirectory>
                            <!-- Output directory for generated Java classes -->
                            <outputDirectory>${project.basedir}/src/main/java</outputDirectory>
                            <stringType>String</stringType>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

---

#### Step 2: Define Avro Schema (employee.avsc)

Create the schema file at `src/main/avro/employee.avsc`:

```json
{
  "type": "record",
  "name": "Employee",
  "namespace": "com.kafkaPrac.kafka.avro",
  "doc": "Avro schema for Employee - Version 1",
  "fields": [
    {
      "name": "id",
      "type": "int",
      "doc": "Unique employee identifier"
    },
    {
      "name": "name",
      "type": "string",
      "doc": "Employee full name"
    },
    {
      "name": "email",
      "type": "string",
      "doc": "Employee email address"
    },
    {
      "name": "department",
      "type": "string",
      "doc": "Department name"
    },
    {
      "name": "salary",
      "type": "double",
      "doc": "Employee salary"
    },
    {
      "name": "phoneNumber",
      "type": ["null", "string"],
      "default": null,
      "doc": "Optional phone number - demonstrates nullable field for backward compatibility"
    },
    {
      "name": "address",
      "type": ["null", "string"],
      "default": null,
      "doc": "Optional address - can be added later without breaking consumers"
    }
  ]
}
```

**Key Points:**
- `"type": ["null", "string"]` - Union type making field optional
- `"default": null` - Required for backward compatibility
- Run `mvn compile` to generate `Employee.java` class

---

#### Step 3: Application Configuration (application.yaml)

**Producer Configuration:**
```yaml
# Server Configuration
server:
  port: 9393

# Kafka Configuration
spring:
  kafka:
    bootstrap-servers: localhost:9092

# Schema Registry Configuration
# This is where Avro schemas are stored and validated
schema:
  registry:
    url: http://localhost:8081

# Application Topics
app:
  kafka:
    topics:
      employee: employee-avro-topic

# Logging
logging:
  level:
    org.apache.kafka: INFO
    io.confluent: INFO
    com.kafkaPrac.kafka: DEBUG
```

**Consumer Configuration:**
```yaml
# Server Configuration
server:
  port: 9494

# Kafka Configuration
spring:
  kafka:
    bootstrap-servers: localhost:9092

# Schema Registry Configuration
schema:
  registry:
    url: http://localhost:8081

# Application Topics
app:
  kafka:
    topics:
      employee: employee-avro-topic
    consumer:
      group-id: avro-consumer-group

# Logging
logging:
  level:
    org.apache.kafka: INFO
    io.confluent: INFO
    com.kafkaPrac.kafka: DEBUG
```

---

#### Step 4: Kafka Producer Configuration (Java Config)

```java
package com.kafkaPrac.kafka.config;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer Configuration with Avro Serialization
 * 
 * KEY CONCEPTS:
 * 1. KafkaAvroSerializer - Serializes Java objects to Avro binary format
 * 2. Schema Registry URL - Where schemas are stored and validated
 * 3. AUTO_REGISTER_SCHEMAS - Automatically register new schemas
 * 
 * FLOW:
 * Employee.java → KafkaAvroSerializer → Schema Registry (stores schema) → Kafka (stores data)
 */
@Configuration
public class KafkaAvroProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    /**
     * Producer configuration for Avro serialization
     */
    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        
        // Kafka broker address
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // Key serializer - String (employee ID as key)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        // Value serializer - Avro (converts Java objects to Avro binary)
        // This is the MAGIC - replaces JsonSerializer
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // Schema Registry URL - where schemas are stored
        // KafkaAvroSerializer contacts this URL to:
        // 1. Register new schemas
        // 2. Validate schema compatibility
        // 3. Get schema ID to embed in message
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // Auto-register schemas when producing messages
        // When true: New schema versions are automatically registered
        // When false: Must manually register schemas (more control in production)
        props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
        
        // Reliability settings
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

---

#### Step 5: Kafka Consumer Configuration (Java Config)

```java
package com.kafkaPrac.kafka.config;

import com.kafkaPrac.kafka.avro.Employee;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Consumer Configuration with Avro Deserialization
 * 
 * KEY CONCEPTS:
 * 1. KafkaAvroDeserializer - Deserializes Avro binary to Java objects
 * 2. Schema Registry URL - Fetches schema to deserialize data
 * 3. SPECIFIC_AVRO_READER - Returns generated class instead of GenericRecord
 * 
 * FLOW:
 * Kafka (binary data) → Schema Registry (fetch schema) → KafkaAvroDeserializer → Employee.java
 * 
 * SCHEMA EVOLUTION:
 * - Consumer can read data even if producer's schema is different (within compatibility rules)
 * - Schema Registry validates compatibility between versions
 * - Backward compatible: New consumer can read old data
 * - Forward compatible: Old consumer can read new data
 */
@Configuration
public class KafkaAvroConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.consumer.group-id}")
    private String groupId;

    @Value("${schema.registry.url}")
    private String schemaRegistryUrl;

    /**
     * Consumer configuration for Avro deserialization
     */
    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        
        // Kafka broker address
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // Consumer group ID
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // Key deserializer - String
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        
        // Value deserializer - Avro (converts Avro binary to Java objects)
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        
        // Schema Registry URL - where to fetch schemas for deserialization
        // KafkaAvroDeserializer contacts this URL to:
        // 1. Get schema by ID embedded in message
        // 2. Deserialize binary data using that schema
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        
        // IMPORTANT: Return specific Avro class (Employee.class) instead of GenericRecord
        // true  = Returns Employee.java (generated class) - Type-safe, IDE support
        // false = Returns GenericRecord (requires field access by name) - More flexible
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        
        // Start from earliest offset if no committed offset exists
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        return props;
    }

    @Bean
    public ConsumerFactory<String, Employee> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Employee> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Employee> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);  // 3 consumer threads
        return factory;
    }
}
```

---

#### Step 6: Message Publisher Service

```java
package com.kafkaPrac.kafka.service;

import com.kafkaPrac.kafka.avro.Employee;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka Avro Message Publisher
 * 
 * WHAT HAPPENS WHEN YOU CALL sendEmployee():
 * 1. Employee object passed to KafkaTemplate
 * 2. KafkaAvroSerializer extracts schema from Employee class
 * 3. Schema sent to Schema Registry (if not already registered)
 * 4. Schema Registry returns schema ID
 * 5. Data serialized to Avro binary format
 * 6. Message format: [Magic Byte][Schema ID (4 bytes)][Avro Data]
 * 7. Binary data sent to Kafka topic
 */
@Service
public class KafkaAvroMessagePublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaAvroMessagePublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.employee}")
    private String employeeTopic;

    public KafkaAvroMessagePublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publish Employee to Kafka using Avro serialization
     */
    public void sendEmployee(Employee employee) {
        log.info("Publishing Employee with Avro: {}", employee);

        // Key = employee ID (for partition routing)
        // Value = Employee object (will be serialized to Avro binary)
        CompletableFuture<SendResult<String, Object>> future = 
                kafkaTemplate.send(employeeTopic, String.valueOf(employee.getId()), employee);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Employee sent successfully - Topic: {}, Partition: {}, Offset: {}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send Employee: {}", ex.getMessage());
            }
        });
    }

    /**
     * Publish Employee to specific partition
     */
    public void sendEmployeeToPartition(Employee employee, int partition) {
        log.info("Publishing Employee to partition {}: {}", partition, employee);

        kafkaTemplate.send(employeeTopic, partition, String.valueOf(employee.getId()), employee)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("Employee sent to partition {} - Offset: {}",
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    } else {
                        log.error("Failed to send Employee: {}", ex.getMessage());
                    }
                });
    }
}
```

---

#### Step 7: Message Consumer Service

```java
package com.kafkaPrac.kafka.consumer;

import com.kafkaPrac.kafka.avro.Employee;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Kafka Avro Message Consumer
 * 
 * WHAT HAPPENS WHEN A MESSAGE ARRIVES:
 * 1. Binary message received from Kafka
 * 2. KafkaAvroDeserializer extracts schema ID from message
 * 3. Schema fetched from Schema Registry using that ID
 * 4. Binary data deserialized to Employee object using schema
 * 5. This method receives typed Employee object
 * 
 * SCHEMA EVOLUTION HANDLING:
 * - If producer adds new optional field → Consumer ignores it (backward compatible)
 * - If producer removes optional field → Consumer gets default value (forward compatible)
 * - Schema Registry ensures compatibility rules are followed
 */
@Service
public class KafkaAvroMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaAvroMessageConsumer.class);

    /**
     * Consume Employee messages from Avro topic
     */
    @KafkaListener(
            topics = "${app.kafka.topics.employee}",
            groupId = "${app.kafka.consumer.group-id}",
            concurrency = "3"
    )
    public void consumeEmployee(ConsumerRecord<String, Employee> record) {
        Employee employee = record.value();
        
        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║           RECEIVED EMPLOYEE (AVRO DESERIALIZED)              ║");
        log.info("╠══════════════════════════════════════════════════════════════╣");
        log.info("║ Partition    : {}", record.partition());
        log.info("║ Offset       : {}", record.offset());
        log.info("║ Key          : {}", record.key());
        log.info("║ ─────────────────────────────────────────────────────────────");
        log.info("║ ID           : {}", employee.getId());
        log.info("║ Name         : {}", employee.getName());
        log.info("║ Email        : {}", employee.getEmail());
        log.info("║ Department   : {}", employee.getDepartment());
        log.info("║ Salary       : {}", employee.getSalary());
        log.info("║ Phone Number : {}", employee.getPhoneNumber());  // May be null (optional)
        log.info("║ Address      : {}", employee.getAddress());      // May be null (optional)
        log.info("╚══════════════════════════════════════════════════════════════╝");

        // Process the employee - business logic
        processEmployee(employee);
    }

    private void processEmployee(Employee employee) {
        // Handle optional fields gracefully (schema evolution)
        if (employee.getPhoneNumber() != null) {
            log.debug("Phone number available: {}", employee.getPhoneNumber());
        }
        
        if (employee.getAddress() != null) {
            log.debug("Address available: {}", employee.getAddress());
        }
    }
}
```

---

#### Step 8: REST Controller (Producer Side)

```java
package com.kafkaPrac.kafka.controller;

import com.kafkaPrac.kafka.avro.Employee;
import com.kafkaPrac.kafka.dto.EmployeeRequest;
import com.kafkaPrac.kafka.service.KafkaAvroMessagePublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * REST Controller for publishing Employee events using Avro
 */
@RestController
@RequestMapping("/avro-producer")
public class EmployeeController {

    private final KafkaAvroMessagePublisher publisher;

    public EmployeeController(KafkaAvroMessagePublisher publisher) {
        this.publisher = publisher;
    }

    /**
     * Publish Employee using Avro serialization
     * 
     * Example Request:
     * POST /avro-producer/employee
     * {
     *   "id": 1,
     *   "name": "John Doe",
     *   "email": "john@company.com",
     *   "department": "Engineering",
     *   "salary": 75000.00,
     *   "phoneNumber": "+1-555-0123",
     *   "address": "123 Main St"
     * }
     */
    @PostMapping("/employee")
    public ResponseEntity<String> publishEmployee(@RequestBody EmployeeRequest request) {
        // Use Avro Builder pattern to create Employee
        // This is the generated class from employee.avsc
        Employee employee = Employee.newBuilder()
                .setId(request.getId())
                .setName(request.getName())
                .setEmail(request.getEmail())
                .setDepartment(request.getDepartment())
                .setSalary(request.getSalary())
                .setPhoneNumber(request.getPhoneNumber())  // Can be null
                .setAddress(request.getAddress())          // Can be null
                .build();

        publisher.sendEmployee(employee);

        return ResponseEntity.ok("Employee published with Avro serialization - ID: " + employee.getId());
    }

    /**
     * Demo: Publish employee with only required fields
     * Shows backward compatibility - optional fields default to null
     */
    @PostMapping("/employee/minimal")
    public ResponseEntity<String> publishMinimalEmployee(@RequestBody EmployeeRequest request) {
        Employee employee = Employee.newBuilder()
                .setId(request.getId())
                .setName(request.getName())
                .setEmail(request.getEmail())
                .setDepartment(request.getDepartment())
                .setSalary(request.getSalary())
                // phoneNumber and address are optional (nullable) - defaults to null
                .build();

        publisher.sendEmployee(employee);

        return ResponseEntity.ok("Minimal Employee published - ID: " + employee.getId());
    }
}
```

---

#### Step 9: DTO Request Class

```java
package com.kafkaPrac.kafka.dto;

/**
 * DTO for Employee request - Used by REST controller
 * Separate from Avro-generated Employee class for flexibility
 */
public class EmployeeRequest {
    private int id;
    private String name;
    private String email;
    private String department;
    private double salary;
    private String phoneNumber;  // Optional
    private String address;       // Optional

    // Getters and Setters
    public int getId() { return id; }
    public void setId(int id) { this.id = id; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }

    public String getDepartment() { return department; }
    public void setDepartment(String department) { this.department = department; }

    public double getSalary() { return salary; }
    public void setSalary(double salary) { this.salary = salary; }

    public String getPhoneNumber() { return phoneNumber; }
    public void setPhoneNumber(String phoneNumber) { this.phoneNumber = phoneNumber; }

    public String getAddress() { return address; }
    public void setAddress(String address) { this.address = address; }
}
```

---

#### How Schema Registration & Validation Works

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SCHEMA REGISTRATION FLOW                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  FIRST MESSAGE (Schema Not Registered):                                      │
│  ──────────────────────────────────────                                     │
│                                                                              │
│  Producer                    Schema Registry               Kafka             │
│     │                              │                         │               │
│     │  1. Send Employee object     │                         │               │
│     │──────────────────────────────▶                         │               │
│     │                              │                         │               │
│     │  2. KafkaAvroSerializer      │                         │               │
│     │     extracts schema          │                         │               │
│     │                              │                         │               │
│     │  3. POST /subjects/          │                         │               │
│     │     employee-avro-topic-value│                         │               │
│     │     /versions                │                         │               │
│     │──────────────────────────────▶                         │               │
│     │                              │                         │               │
│     │  4. Schema Registry:         │                         │               │
│     │     - Validates schema       │                         │               │
│     │     - Stores in _schemas     │                         │               │
│     │     - Returns ID: 1          │                         │               │
│     │◀──────────────────────────────                         │               │
│     │                              │                         │               │
│     │  5. Serialize to binary:     │                         │               │
│     │     [0][Schema ID: 1][Data]  │                         │               │
│     │                              │                         │               │
│     │  6. Send to Kafka            │                         │               │
│     │──────────────────────────────────────────────────────▶│               │
│     │                              │                         │               │
│                                                                              │
│  SUBSEQUENT MESSAGES (Schema Already Registered):                            │
│  ───────────────────────────────────────────────                            │
│                                                                              │
│  Producer                    Schema Registry               Kafka             │
│     │                              │                         │               │
│     │  1. Send Employee object     │                         │               │
│     │                              │                         │               │
│     │  2. Check local cache        │                         │               │
│     │     → Schema ID: 1 found     │                         │               │
│     │                              │                         │               │
│     │  3. Serialize directly       │                         │               │
│     │     (no registry call!)      │                         │               │
│     │                              │                         │               │
│     │  4. Send to Kafka            │                         │               │
│     │──────────────────────────────────────────────────────▶│               │
│     │                              │                         │               │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                    SCHEMA VALIDATION FLOW                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  WHEN PRODUCER TRIES TO REGISTER NEW SCHEMA VERSION:                        │
│  ──────────────────────────────────────────────────                         │
│                                                                              │
│  1. Producer sends new Employee with additional field "joiningDate"         │
│                                                                              │
│  2. KafkaAvroSerializer sends new schema to Schema Registry                 │
│                                                                              │
│  3. Schema Registry checks compatibility:                                    │
│                                                                              │
│     ┌─────────────────────────────────────────────────────────────────┐    │
│     │ Compatibility Check (BACKWARD mode - default)                   │    │
│     │                                                                  │    │
│     │ Question: Can consumers with OLD schema read NEW data?          │    │
│     │                                                                  │    │
│     │ NEW FIELD: "joiningDate"                                        │    │
│     │                                                                  │    │
│     │ ✅ COMPATIBLE IF:                                                │    │
│     │    - Field has default value                                    │    │
│     │    - Field is nullable: ["null", "string"]                      │    │
│     │                                                                  │    │
│     │ ❌ INCOMPATIBLE IF:                                              │    │
│     │    - Field is required (no default)                             │    │
│     │    - Would break existing consumers                             │    │
│     └─────────────────────────────────────────────────────────────────┘    │
│                                                                              │
│  4. If COMPATIBLE:                                                           │
│     - New schema registered as version 2                                     │
│     - Returns schema ID: 2                                                   │
│     - Producer continues                                                     │
│                                                                              │
│  5. If INCOMPATIBLE:                                                         │
│     - Schema rejected with 409 Conflict                                      │
│     - Producer throws SerializationException                                 │
│     - Message NOT sent - prevents breaking consumers                         │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Docker Compose with Schema Registry (KRaft Mode)

```yaml
# Docker Compose for Kafka with Schema Registry (KRaft Mode - No Zookeeper!)
# Required for Avro-based producer and consumer
#
# Services:
#   1. Kafka Broker (Port 9092) - Message storage (KRaft mode - built-in consensus)
#   2. Schema Registry (Port 8081) - Schema storage for Avro
#
# Usage:
#   docker-compose up -d     # Start all services
#   docker-compose ps        # Check status
#   docker-compose down      # Stop all services

version: '3.8'

services:
  # Kafka Broker with KRaft mode (No Zookeeper needed!)
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    ports:
      - "9092:9092"
      - "9101:9101"
    environment:
      # KRaft Settings
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      
      # Listener Configuration
      KAFKA_LISTENERS: PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      
      # Cluster Settings
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      
      # KRaft Cluster ID (generate with: kafka-storage random-uuid)
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
      
      # Log Settings
      KAFKA_LOG_DIRS: /tmp/kraft-combined-logs
    healthcheck:
      test: ["CMD", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"]
      interval: 10s
      timeout: 5s
      retries: 5

  # Schema Registry - Schema storage and validation for Avro
  # This is REQUIRED for Avro serialization/deserialization
  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    container_name: schema-registry
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
      SCHEMA_REGISTRY_DEBUG: "true"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8081/subjects"]
      interval: 10s
      timeout: 5s
      retries: 5
```

### Verifying Schema Registration

Once your Producer sends a message, the schema is auto-registered. Verify with:

```bash
# List all registered schemas
curl http://localhost:8081/subjects
# Output: ["employee-topic-value"]

# Get latest schema
curl http://localhost:8081/subjects/employee-topic-value/versions/latest
# Output: {"subject":"employee-topic-value","version":1,"id":1,"schema":"{...}"}

# Get all versions
curl http://localhost:8081/subjects/employee-topic-value/versions
# Output: [1, 2, 3]
```

### Configuration Summary

**Producer Config (Avro)**:
```java
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
props.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
```

**Consumer Config (Avro)**:
```java
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
```

### When to Use Avro vs JSON

| Use Case | Recommendation |
|----------|----------------|
| Prototyping / POC | JSON (simpler setup) |
| Small team, stable schema | JSON |
| Enterprise / Large scale | Avro |
| Multiple teams sharing topics | Avro (contract enforcement) |
| High throughput (millions/sec) | Avro (smaller, faster) |
| Schema changes frequently | Avro (evolution support) |

---

## 📊 Complete Architecture Summary

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE KAFKA ECOSYSTEM                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        INFRASTRUCTURE                                │   │
│  │                                                                       │   │
│  │   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐             │   │
│  │   │   Kafka     │    │   Schema    │    │  Control    │             │   │
│  │   │   Broker    │    │  Registry   │    │  Center     │             │   │
│  │   │  (KRaft)    │    │             │    │  (Optional) │             │   │
│  │   │  Port:9092  │    │  Port:8081  │    │  Port:9021  │             │   │
│  │   └─────────────┘    └─────────────┘    └─────────────┘             │   │
│  │                                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                         TOPICS                                        │   │
│  │                                                                       │   │
│  │   ┌───────────┐  ┌───────────────┐  ┌───────────────┐  ┌─────────┐  │   │
│  │   │ my-topic  │  │ my-topic      │  │ my-topic      │  │my-topic │  │   │
│  │   │           │  │ -retry-0      │  │ -retry-1      │  │  -dlt   │  │   │
│  │   │ [Main]    │  │ [Retry 1]     │  │ [Retry 2]     │  │ [Dead]  │  │   │
│  │   └───────────┘  └───────────────┘  └───────────────┘  └─────────┘  │   │
│  │                                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                       APPLICATIONS                                    │   │
│  │                                                                       │   │
│  │   PRODUCER (Port 9191/9393)       CONSUMER (Port 9292/9494)          │   │
│  │   ┌─────────────────────┐         ┌─────────────────────┐            │   │
│  │   │ KafkaProducerConfig │         │ KafkaConsumerConfig │            │   │
│  │   │ • Serializer        │         │ • Deserializer      │            │   │
│  │   │ • Schema Registry   │         │ • Schema Registry   │            │   │
│  │   └─────────────────────┘         └─────────────────────┘            │   │
│  │   ┌─────────────────────┐         ┌─────────────────────┐            │   │
│  │   │ MessagePublisher    │         │ MessageConsumer     │            │   │
│  │   │ • send()            │         │ • @KafkaListener    │            │   │
│  │   │ • sendToPartition() │         │ • @RetryableTopic   │            │   │
│  │   └─────────────────────┘         │ • @DltHandler       │            │   │
│  │                                   └─────────────────────┘            │   │
│  │                                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                      KEY CONFIGURATIONS                               │   │
│  │                                                                       │   │
│  │   JSON:                          AVRO:                                │   │
│  │   • JsonSerializer               • KafkaAvroSerializer                │   │
│  │   • JsonDeserializer             • KafkaAvroDeserializer              │   │
│  │   • No schema registry           • Schema Registry required           │   │
│  │                                                                       │   │
│  │   RETRY:                         DLT:                                 │   │
│  │   • @RetryableTopic              • @DltHandler                        │   │
│  │   • @Backoff(delay, multiplier)  • Logs, alerts, reprocessing        │   │
│  │   • include/exclude exceptions                                        │   │
│  │                                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

Conclusion
Setting up Kafka used to require juggling Zookeeper instances and writing messy YAML properties. Today, with the introduction of KRaft mode, Docker, and Spring Boot's powerful Java Configuration Classes, you can spin up a highly concurrent, production-grade message broker in minutes.

We've covered:
- **Core Concepts**: Brokers, Topics, Partitions, Consumer Groups, Offsets
- **Modern Setup**: KRaft mode (no Zookeeper), Docker Compose
- **Production Patterns**: Config classes, partition routing, concurrency
- **Error Handling**: Retry with exponential backoff, Dead Letter Topics
- **Schema Evolution**: Avro serialization, Schema Registry, compatibility rules

Whether you are decoupling monoliths, dealing with strict partition routing, building bulletproof integration tests, or managing schema evolution across teams, understanding how Brokers, Topics, Consumer Groups, Serialization, Error Handling, and Schema Registry interact is the ultimate key to mastering distributed systems.
