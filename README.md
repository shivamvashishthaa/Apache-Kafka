# Apache Kafka – Complete Learning & Production Engineering Guide

> **Learning approach:** Original course concepts + missing fundamentals + production engineering practices.  
> **Technology focus:** Java 21, Spring Boot, Spring Kafka, PostgreSQL, Docker, Kafka, Schema Registry, Avro and Testcontainers.  
> **Document type:** Conceptual + practical + architecture + production readiness.

---

# Table of Contents

1. [Learning Roadmap](#1-learning-roadmap)
2. [Kafka Introduction](#2-kafka-introduction)
3. [Kafka Architecture and Internals](#3-kafka-architecture-and-internals)
4. [Kafka Installation and Docker Setup](#4-kafka-installation-and-docker-setup)
5. [Topics, Partitions and Replication](#5-topics-partitions-and-replication)
6. [Kafka CLI and Kafka Tools](#6-kafka-cli-and-kafka-tools)
7. [Kafka Producer](#7-kafka-producer)
8. [Producer Reliability and Performance](#8-producer-reliability-and-performance)
9. [Kafka Consumer](#9-kafka-consumer)
10. [Consumer Groups, Offsets and Rebalancing](#10-consumer-groups-offsets-and-rebalancing)
11. [Message Delivery Semantics](#11-message-delivery-semantics)
12. [Spring Boot Kafka Integration](#12-spring-boot-kafka-integration)
13. [Error Handling, Retry and Dead Letter Topics](#13-error-handling-retry-and-dead-letter-topics)
14. [Transactional Outbox Pattern](#14-transactional-outbox-pattern)
15. [Kafka Transactions and Exactly-Once Processing](#15-kafka-transactions-and-exactly-once-processing)
16. [Avro and Schema Registry](#16-avro-and-schema-registry)
17. [Schema Evolution and Compatibility](#17-schema-evolution-and-compatibility)
18. [Kafka Integration Testing with Testcontainers](#18-kafka-integration-testing-with-testcontainers)
19. [Kafka Security](#19-kafka-security)
20. [Kafka Monitoring and Observability](#20-kafka-monitoring-and-observability)
21. [Kafka Performance Tuning](#21-kafka-performance-tuning)
22. [Kafka Production Deployment](#22-kafka-production-deployment)
23. [Production Architecture](#23-production-architecture)
24. [Failure Scenarios and Troubleshooting](#24-failure-scenarios-and-troubleshooting)
25. [Hands-on Implementation Roadmap](#25-hands-on-implementation-roadmap)
26. [Production Readiness Checklist](#26-production-readiness-checklist)
27. [Interview Questions](#27-interview-questions)
28. [Quick Revision Cheat Sheet](#28-quick-revision-cheat-sheet)
29. [References](#29-references)

---

# 1. Learning Roadmap

Is guide mein Kafka ko sirf message publish aur consume karne tak limit nahi rakhenge.

Hum Kafka ko ek distributed event streaming platform ke roop mein samjhenge.

| Phase | Topics | Objective |
|---|---|---|
| 1 | Introduction, Architecture, Broker | Kafka internals samajhna |
| 2 | Installation, Docker, CLI | Kafka environment setup |
| 3 | Topics, Partitions, Replication | Message storage and distribution |
| 4 | Producer | Java application se messages publish karna |
| 5 | Consumer | Messages consume aur process karna |
| 6 | Reliability | Retry, offset, idempotency, delivery guarantees |
| 7 | Outbox | Database aur Kafka consistency |
| 8 | Serialization | Avro and Schema Registry |
| 9 | Testing | Testcontainers integration testing |
| 10 | Production | Security, monitoring, tuning, deployment |

## 1.1 Original course aur additional learning

Original course mein covered practical areas:

- Kafka installation and topic management.
- CLI producer and consumer.
- Kafka Docker Compose setup.
- Spring Boot producer and consumer.
- CompletableFuture callback.
- NewTopic configuration.
- Consumer groups and partition distribution.
- Transactional Outbox.
- Kafka retry and DLT.
- Testcontainers.
- Avro and Schema Registry.
- Schema evolution.
- Control Center.

Additional learning jo course mein missing ya incomplete thi:

- Kafka internals and KRaft.
- Replication and ISR.
- Producer reliability configurations.
- Consumer offset management and rebalancing.
- Delivery semantics.
- Idempotent processing.
- Kafka transactions.
- Production-grade Outbox.
- Security and ACL.
- Monitoring and performance tuning.
- Deployment and disaster recovery.

---

# 2. Kafka Introduction

## 2.1 What is Apache Kafka?

Apache Kafka ek distributed event streaming platform hai.

Iska use applications ke beech messages ya events exchange karne, store karne aur consume karne ke liye hota hai.

Example:

E-commerce application mein customer order place karta hai.

Order service ko ye information multiple services ko deni ho sakti hai:

- Payment Service
- Inventory Service
- Notification Service
- Analytics Service
- Shipping Service

Har service ko directly HTTP request bhejne ke bajay Order Service Kafka topic par event publish kar sakti hai.

```text
                 Order Service
                       |
                       |
                  Kafka Topic
                       |
          +------------+------------+
          |            |            |
          v            v            v
      Payment      Inventory    Notification
      Service       Service       Service
```

## 2.2 Why Kafka?

Without Kafka:

```text
Order Service
    |
    +----> Payment Service
    |
    +----> Inventory Service
    |
    +----> Notification Service
```

Problems:

- Services tightly coupled ho sakti hain.
- Ek downstream service unavailable hui to request fail ho sakti hai.
- Multiple HTTP calls manage karne padte hain.
- Traffic spikes handle karna difficult ho sakta hai.
- Message replay ka built-in durable log available nahi hota.

With Kafka:

```text
Order Service
     |
     v
Kafka
     |
     +----> Payment Service
     |
     +----> Inventory Service
     |
     +----> Notification Service
```

Benefits:

1. Loose coupling.
2. Asynchronous communication.
3. Independent consumer scaling.
4. Durable event storage.
5. Replay capability.
6. High throughput.
7. Multiple independent consumers.

## 2.3 Queue vs Pub/Sub vs Event Streaming

| Feature | Traditional Queue | Pub/Sub | Kafka |
|---|---|---|---|
| Message consumption | Usually one competing consumer | Multiple subscribers | Multiple consumer groups |
| Message storage | Broker dependent | Broker dependent | Durable log |
| Replay | Usually limited | Depends on system | Supported through offsets |
| Ordering | Queue dependent | Topic dependent | Within a partition |
| Scaling | Queue dependent | Subscriber dependent | Partition and consumer based |

**Important:** Kafka ko traditional queue ka exact replacement mat samajhna. Kafka ka core model append-only distributed log hai.

---

# 3. Kafka Architecture and Internals

Ye section original course ke practical setup se pehle understand karna zaroori hai.

## 3.1 Core Components

| Component | Responsibility |
|---|---|
| Producer | Messages publish karta hai |
| Consumer | Messages read karta hai |
| Broker | Messages store aur serve karta hai |
| Topic | Logical message category |
| Partition | Topic ka ordered log |
| Offset | Partition ke andar record position |
| Consumer Group | Consumers ka logical group |
| Controller | Cluster metadata and coordination |
| Replication | Data copies maintain karna |

## 3.2 Kafka Cluster

Kafka cluster multiple brokers ka group hota hai.

```text
                 Kafka Cluster
        +-----------------------------+
        |                             |
        |   Broker 1                  |
        |   Broker 2                  |
        |   Broker 3                  |
        |                             |
        +-----------------------------+
```

Har broker cluster mein ek unique broker ID ke saath identify hota hai.

Example:

```text
Broker 1 -> broker.id=1
Broker 2 -> broker.id=2
Broker 3 -> broker.id=3
```

Producer aur consumer kisi ek bootstrap server se connect kar sakte hain. Kafka client metadata retrieve karke required partition ke leader broker se communicate karta hai.

## 3.3 Kafka Broker

Broker Kafka ka server process hai.

Broker responsibilities:

- Topic partitions host karna.
- Messages append karna.
- Consumers ko records serve karna.
- Replication coordinate karna.
- Metadata and cluster operations mein participate karna.

Ek broker multiple topics aur partitions host kar sakta hai.

## 3.4 Topic

Topic messages ka logical container hai.

Examples:

```text
orders
payments
inventory
notifications
user-events
```

Topic ke andar actual data partitions mein store hota hai.

## 3.5 Partition

Partition ek ordered append-only log hota hai.

Example:

```text
Topic: orders

Partition 0:
Offset 0 -> Order A
Offset 1 -> Order B
Offset 2 -> Order C

Partition 1:
Offset 0 -> Order D
Offset 1 -> Order E
```

Important points:

- Har partition ka apna offset hota hai.
- Ordering ek partition ke andar guaranteed hoti hai.
- Different partitions ke beech global ordering guarantee nahi hoti.
- Partition count consumer parallelism aur storage distribution ko influence karta hai.

## 3.6 Offset

Offset partition ke andar record ki position identify karta hai.

Example:

```text
Partition 0

Offset 0 -> Event A
Offset 1 -> Event B
Offset 2 -> Event C
Offset 3 -> Event D
```

Consumer agar offset 2 se continue karta hai to uske liye previously processed records ke baad ka data relevant hoga.

**Important:** Offset global topic sequence number nahi hai. Har partition ka offset independent hota hai.

## 3.7 Controller and Cluster Metadata

Kafka cluster mein controller metadata management aur partition leadership coordination handle karta hai.

Modern Kafka architecture mein controller role KRaft quorum ke through manage hota hai.

## 3.8 ZooKeeper vs KRaft

Older Kafka deployments ZooKeeper use karte the.

Modern Kafka architecture KRaft mode use karti hai.

| Feature | ZooKeeper Mode | KRaft Mode |
|---|---|---|
| Metadata management | ZooKeeper | Kafka Raft quorum |
| Extra service | Required | Not required |
| Architecture | Separate coordination system | Kafka-native metadata management |
| New deployments | Legacy architecture | Preferred approach |

New learning aur deployments mein KRaft architecture ko priority deni chahiye.

---

# 4. Kafka Installation and Docker Setup

Original course mein Kafka installation aur Docker Compose ke through infrastructure setup cover hua tha.

## 4.1 Installation Options

Kafka ko multiple ways se run kar sakte hain:

1. Local installation.
2. Docker container.
3. Docker Compose.
4. Kubernetes.
5. Managed Kafka service.

Learning ke liye Docker Compose practical approach hai.

## 4.2 Docker Compose Architecture

Example local lab:

```text
+--------------------------------------+
|             Docker Host              |
|                                      |
|  +-------------------------------+   |
|  | Kafka Broker                  |   |
|  | Internal: 9092                |   |
|  +-------------------------------+   |
|                                      |
|  +-------------------------------+   |
|  | Schema Registry               |   |
|  | Port: 8081                    |   |
|  +-------------------------------+   |
|                                      |
|  +-------------------------------+   |
|  | Kafka UI / Control Center     |   |
|  | Port: 9021 (if configured)    |   |
|  +-------------------------------+   |
+--------------------------------------+
```

### KRaft-based local lab configuration

Neeche ka example local learning ke liye hai. Production cluster mein node roles, storage, security aur replication configuration alag se design karni hogi.

```yaml
services:

  kafka:
    image: apache/kafka:<pinned-version>

    container_name: kafka

    ports:
      - "9092:9092"

    environment:
      KAFKA_NODE_ID: 1

      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_LISTENERS: >
        PLAINTEXT://:9092,
        CONTROLLER://:9093

      KAFKA_ADVERTISED_LISTENERS: >
        PLAINTEXT://localhost:9092

      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: >
        CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT

      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1

      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1

    volumes:
      - kafka-data:/var/lib/kafka/data

volumes:
  kafka-data:
```

`<pinned-version>` ko apne selected, compatible Kafka image version se replace karna hoga. Production mein `latest` tag use nahi karna chahiye.

**Configuration notes:**

- `KAFKA_NODE_ID`: Kafka node ki unique identity.
- `KAFKA_PROCESS_ROLES`: Node broker, controller ya dono roles perform karega.
- `KAFKA_LISTENERS`: Kafka kin interfaces aur ports par listen karega.
- `KAFKA_ADVERTISED_LISTENERS`: Clients ko connection ke liye kaunsa address bataya jayega.
- `KAFKA_CONTROLLER_QUORUM_VOTERS`: KRaft controller quorum members.
- `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`: Internal offsets topic ki replication.
- `kafka-data`: Broker data persistence.

**Warning:** Single-node local setup production high availability provide nahi karta. Replication factor 1 sirf lab ke liye hai.

## 4.3 Start and Stop Commands

Docker host machine par:

```bash
# Compose services start karo
docker compose up -d

# Running containers check karo
docker compose ps

# Logs dekho
docker compose logs -f kafka

# Services stop karo
docker compose down

# Container ke saath data bhi remove karna ho to
# WARNING: Named volume ka data delete ho jayega
docker compose down -v
```

## 4.4 Docker Networking and Advertised Listeners

Ye production mein frequently aane wali problem hai.

Example:

- Spring Boot application host machine par run ho rahi hai.
- Kafka Docker container mein run ho raha hai.

Host application ko `localhost:9092` accessible ho sakta hai.

Lekin agar Spring Boot bhi Docker container mein hai to uske liye `localhost` usi application container ko refer karega, Kafka ko nahi.

Docker network ke andar:

```text
Spring Boot Container
        |
        | kafka:9092
        v
Kafka Container
```

Host machine se:

```text
localhost:9092
```

Isliye internal aur external listeners ko correctly configure karna zaroori hai.

---

# 5. Topics, Partitions and Replication

## 5.1 Topic Creation

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 1
```

Explanation:

- `--bootstrap-server`: Kafka broker endpoint.
- `--create`: New topic create karna.
- `--topic`: Topic name.
- `--partitions`: Partition count.
- `--replication-factor`: Replica copies ki count.

Local single-broker lab mein replication factor 1 valid hai.

Production mein replication factor 3 commonly consider kiya jata hai, lekin cluster size, availability requirements aur storage budget ke according decide karna hota hai.

## 5.2 List Topics

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

## 5.3 Describe Topic

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic orders
```

Isse partition count, leader, replicas aur ISR information milti hai.

## 5.4 Leader and Follower

Replicated partition mein:

- Leader partition client read/write requests handle karta hai.
- Follower leader se data replicate karta hai.
- Leader unavailable hone par eligible in-sync replica leader ban sakti hai.

Example:

```text
Partition 0

Broker 1 -> Leader
Broker 2 -> Follower
Broker 3 -> Follower
```

## 5.5 Replication Factor

Replication factor batata hai ki partition ki total copies kitni maintain hongi.

Example:

```text
Replication Factor = 3

Broker 1 -> Replica
Broker 2 -> Replica
Broker 3 -> Replica
```

Replication factor 3 ka matlab har message ki teen copies maintain karne ka target hai.

## 5.6 ISR – In-Sync Replicas

ISR ka full form In-Sync Replicas hai.

Ye un replicas ka set hai jo leader ke saath sufficiently synchronized hain according to Kafka replication rules.

Example:

```text
Replicas:
Broker 1 -> Leader
Broker 2 -> ISR
Broker 3 -> Out of Sync
```

ISR health important hai because acknowledgement and availability decisions isse affect hote hain.

## 5.7 `min.insync.replicas`

Ye setting define karti hai ki successful write acknowledgement ke liye kitni in-sync replicas required hain, jab producer `acks=all` use karta hai.

Example production-oriented policy:

```properties
replication.factor=3
min.insync.replicas=2
```

Is setup mein `acks=all` ke saath at least 2 in-sync replicas available honi chahiye.

Ye availability aur durability ka trade-off hai.

## 5.8 Partition Count Trade-offs

More partitions ka matlab:

- More parallelism possible.
- More consumer concurrency possible.
- More metadata and file handles.
- More replication and recovery work.
- Rebalancing overhead increase ho sakta hai.

Partition count sirf consumers ki current count dekh kar decide mat karo. Expected throughput, ordering keys, growth, broker capacity aur operational limits consider karo.

---

# 6. Kafka CLI and Kafka Tools

Original course mein CLI producer, consumer aur Offset Explorer ka practical use cover hua tha.

## 6.1 CLI Producer

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders
```

Ab terminal mein messages type kar sakte ho.

## 6.2 CLI Consumer

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

`--from-beginning` available retained records ko beginning se read karne ki request karta hai, jab current group ke liye committed offset available nahi hota.

## 6.3 Consumer Group

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group order-service-group
```

## 6.4 Consumer Group Details

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

Specific group:

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group order-service-group
```

Is command se partition assignment, current offset, log end offset aur lag samajhne mein help milti hai.

## 6.5 Reset Offsets

```bash
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group order-service-group \
  --topic orders \
  --reset-offsets \
  --to-earliest \
  --execute
```

**Warning:** Offset reset se records reprocess ho sakte hain. Production mein reset se pehle impact analysis aur approval zaroori hai.

## 6.6 Kafka UI Tools

Common tools:

- Offset Explorer.
- Kafka UI.
- Confluent Control Center.

Use cases:

- Topic inspection.
- Partition distribution.
- Consumer groups.
- Message inspection.
- Schema Registry visibility.
- Operational debugging.

UI tool broker ka replacement nahi hota. Ye sirf management and visibility provide karta hai.

---

# 7. Kafka Producer

## 7.1 Producer Kya Hai?

Producer ek application component hai jo Kafka topic par records publish karta hai.

Example:

```text
Order Service
      |
      v
Kafka Producer
      |
      v
orders topic
```

## 7.2 Kafka Record Structure

Kafka record ke important parts:

| Field | Meaning |
|---|---|
| Key | Record identity / partition routing input |
| Value | Actual event payload |
| Headers | Additional metadata |
| Timestamp | Record timestamp |
| Partition | Target partition |
| Offset | Position within partition |

Example:

```json
{
  "key": "ORDER-101",
  "value": {
    "orderId": "ORDER-101",
    "status": "CREATED"
  },
  "headers": {
    "eventType": "OrderCreated"
  }
}
```

## 7.3 Message Key

Key partition selection mein important role play karti hai.

Example:

```text
Key = ORDER-101
Key = ORDER-102
Key = ORDER-103
```

Same key ko same partition par route karne se related records ki ordering maintain karna easier hota hai, provided partitioning configuration stable rahe.

Example:

```text
orderId = ORDER-101
      |
      v
Partition 1
      |
      +--> OrderCreated
      +--> PaymentCompleted
      +--> OrderShipped
```

**Important:** Agar key null hai to default partitioner batching and partition availability ke according records distribute kar sakta hai. Equal distribution guaranteed nahi hai.

## 7.4 Spring Boot Dependencies

Maven:

```xml
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

Version ko Spring Boot dependency management ke through compatible rakho.

## 7.5 Kafka Producer Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092

    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

      acks: all

      retries: 10

      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
        compression.type: zstd
        linger.ms: 5
        batch.size: 32768
```

Ye ek illustrative configuration hai. Retry, timeout, batching aur throughput values ko workload testing ke basis par tune karna hoga.

## 7.6 Producer Service

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topics.orders}")
    private String topic;

    public CompletableFuture<SendResult<String, OrderEvent>> publish(
            OrderEvent event) {

        return kafkaTemplate.send(
                topic,
                event.orderId(),
                event
        ).whenComplete((result, exception) -> {

            if (exception != null) {
                log.error(
                    "Kafka publish failed for orderId={}",
                    event.orderId(),
                    exception
                );
                return;
            }

            RecordMetadata metadata =
                    result.getRecordMetadata();

            log.info(
                "Published orderId={}, partition={}, offset={}",
                event.orderId(),
                metadata.partition(),
                metadata.offset()
            );
        });
    }
}
```

## 7.7 CompletableFuture Callback

Original course mein asynchronous callback cover hua tha.

Kafka send operation asynchronous hota hai.

`CompletableFuture` se:

- Success callback.
- Failure callback.
- Broker acknowledgement result.
- Partition and offset information.

Important: Sirf `send()` call karne ka matlab broker acknowledgement receive ho gaya, aisa nahi hai.

Agar business operation ko successful publish acknowledgement chahiye to future ko correctly handle karna zaroori hai.

## 7.8 NewTopic Configuration

Original course mein `NewTopic` bean se topic creation cover hua tha.

```java
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ordersTopic() {

        return TopicBuilder.name("orders")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

Lab ke liye suitable hai.

Production mein:

- Topic provisioning controlled honi chahiye.
- Replication factor cluster capacity ke according hona chahiye.
- ACL and retention configuration apply honi chahiye.
- Infrastructure provisioning ko application startup se separate rakhna better hai.

---

# 8. Producer Reliability and Performance

Original course producer publish flow dikhata hai. Production mein delivery reliability ke liye additional settings samajhna zaroori hai.

## 8.1 `acks`

`acks` define karta hai ki producer ko successful write ke liye broker se kitna acknowledgement chahiye.

| Value | Meaning |
|---|---|
| `acks=0` | Producer acknowledgement wait nahi karta |
| `acks=1` | Leader acknowledgement |
| `acks=all` | Required in-sync replicas se acknowledgement |

Production mein durability important ho to `acks=all` commonly preferred hai.

Lekin actual durability replication factor, ISR, `min.insync.replicas` aur failure assumptions par depend karti hai.

## 8.2 Retries

Temporary network ya broker errors par producer retry kar sakta hai.

```yaml
spring:
  kafka:
    producer:
      retries: 10
```

Retries ke saath delivery timeout aur request timeout bhi carefully configure karne chahiye.

## 8.3 Idempotent Producer

```yaml
spring:
  kafka:
    producer:
      properties:
        enable.idempotence: true
```

Idempotent producer retry ke karan same producer session ke records ki duplicate writes ko prevent karne mein help karta hai.

**Important distinction:**

- Producer idempotence Kafka producer retry duplication address karti hai.
- Ye business-level duplicate event creation ko automatically prevent nahi karti.
- Ye consumer-side duplicate processing ko automatically prevent nahi karti.

## 8.4 Batching

Producer multiple records ko batch mein send kar sakta hai.

Important settings:

| Property | Purpose |
|---|---|
| `batch.size` | Batch size target |
| `linger.ms` | Batch collect karne ka wait |
| `compression.type` | Compression algorithm |
| `buffer.memory` | Producer buffer memory |

Trade-off:

- Larger batches → throughput improve ho sakta hai.
- Larger linger → latency increase ho sakti hai.
- Compression → network usage reduce ho sakta hai, CPU cost badh sakti hai.

## 8.5 Partitioner

Partitioner decide karta hai record kis partition mein jayega.

Common approaches:

- Key-based partitioning.
- Custom partitioner.
- Null-key partitioning behavior.

Custom partitioner tab use karo jab business routing requirements clearly justify karti hon.

## 8.6 Ordering Guarantee

Kafka ordering guarantee partition-level hoti hai.

Agar same order ke saare events same key se publish hote hain aur same partition mein route hote hain, to ordering maintain ki ja sakti hai.

Multiple partitions ke across global ordering automatically available nahi hoti.

---

# 9. Kafka Consumer

## 9.1 Consumer Kya Hai?

Consumer Kafka topic se records read karta hai aur application logic execute karta hai.

```text
Kafka Topic
     |
     v
Kafka Consumer
     |
     v
Business Logic
     |
     v
Database / External API
```

## 9.2 Spring Boot Consumer Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092

    consumer:
      group-id: order-service-group

      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer

      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer

      auto-offset-reset: earliest

      enable-auto-commit: false

      properties:
        spring.json.trusted.packages: com.example.events
```

`auto-offset-reset` sirf tab apply hota hai jab group ke liye valid committed offset available nahi hota.

| Value | Behavior |
|---|---|
| `earliest` | Available retained data ke earliest offset se |
| `latest` | New records se |
| `none` | Offset unavailable ho to exception |

## 9.3 Consumer Listener

```java
@Component
@Slf4j
public class OrderEventConsumer {

    @KafkaListener(
        topics = "${app.kafka.topics.orders}",
        groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(OrderEvent event) {

        log.info(
            "Received order event: {}",
            event.orderId()
        );

        // Business processing
    }
}
```

## 9.4 ConsumerRecord

Agar metadata bhi chahiye:

```java
@KafkaListener(
    topics = "${app.kafka.topics.orders}",
    groupId = "order-service-group"
)
public void consume(ConsumerRecord<String, OrderEvent> record) {

    log.info(
        "Key={}, Partition={}, Offset={}",
        record.key(),
        record.partition(),
        record.offset()
    );

    OrderEvent event = record.value();

    // Business processing
}
```

## 9.5 Consumer Processing Flow

```text
Poll Records
     |
     v
Deserialize
     |
     v
Validate
     |
     v
Execute Business Logic
     |
     v
Persist Result
     |
     v
Commit Offset
```

Offset commit strategy ko business processing ke saath coordinate karna important hai.

---

# 10. Consumer Groups, Offsets and Rebalancing

## 10.1 Consumer Group

Consumer group multiple consumers ka logical group hai.

Example:

```text
Topic: orders
Partitions: 3

Consumer Group: order-service

Consumer 1 -> Partition 0
Consumer 2 -> Partition 1
Consumer 3 -> Partition 2
```

## 10.2 Parallelism Limit

Ek consumer group mein ek partition ek time par ek consumer ko assign hota hai.

Example:

| Partitions | Consumers | Active Consumers |
|---:|---:|---:|
| 3 | 1 | 1 |
| 3 | 2 | 2 |
| 3 | 3 | 3 |
| 3 | 4 | 3 |
| 3 | 6 | 3 |

Extra consumers idle reh sakte hain for that topic and group.

## 10.3 Multiple Consumer Groups

```text
                  orders topic
                       |
            +----------+----------+
            |                     |
            v                     v
      Payment Group         Notification Group
            |                     |
      Payment Consumers     Notification Consumers
```

Different consumer groups independently same topic ke records consume kar sakte hain.

## 10.4 Offset Management

Consumer offsets Kafka ke internal `__consumer_offsets` topic mein store hote hain.

Important concepts:

- Current position.
- Committed offset.
- Last processed record.
- Log end offset.
- Consumer lag.

## 10.5 Auto Commit vs Manual Commit

Auto commit mein Kafka consumer configuration ke according offsets periodically commit hote hain.

Manual commit mein application processing ke baad offset commit control kar sakti hai.

Production use case mein manual acknowledgement ya carefully designed auto-commit strategy consider karni chahiye.

Spring Kafka example:

```java
@KafkaListener(
    topics = "orders",
    containerFactory = "manualAckKafkaListenerContainerFactory"
)
public void consume(
        OrderEvent event,
        Acknowledgment acknowledgment) {

    processOrder(event);

    // Processing successful hone ke baad acknowledge
    acknowledgment.acknowledge();
}
```

Is example mein listener container ko manual acknowledgement mode mein configure karna required hai.

## 10.6 Rebalancing

Consumer group membership ya partition assignment change hone par rebalancing hoti hai.

Common reasons:

- Consumer join.
- Consumer leave.
- Consumer crash.
- Partition count change.
- Subscription change.
- Session timeout.
- Poll interval violation.

Rebalancing ke dauran processing temporarily pause ho sakti hai.

## 10.7 Assignment Strategies

Common assignment strategies:

- RangeAssignor.
- RoundRobinAssignor.
- StickyAssignor.
- CooperativeStickyAssignor.

Cooperative rebalancing unnecessary partition movement reduce karne mein help kar sakti hai.

Exact behavior client version aur configuration par depend karta hai.

## 10.8 Consumer Lag

Consumer lag generally log end offset aur committed consumer position ke beech ka difference represent karta hai.

Example:

```text
Log End Offset = 1000
Consumer Offset = 800

Approximate Lag = 200
```

Lag continuously increase ho raha hai to consumer processing throughput incoming message rate se kam ho sakti hai.

---

# 11. Message Delivery Semantics

Kafka applications mein delivery semantics samajhna critical hai.

## 11.1 At-Most-Once

Message zero ya one time process ho sakta hai.

Possible scenario:

1. Consumer offset commit karta hai.
2. Business processing se pehle crash ho jata hai.
3. Restart ke baad committed offset ke aage se read hota hai.
4. Message skip ho sakta hai.

Result: Message loss possible.

## 11.2 At-Least-Once

Message one or more times process ho sakta hai.

Possible scenario:

1. Consumer message read karta hai.
2. Database transaction commit hoti hai.
3. Offset commit hone se pehle consumer crash ho jata hai.
4. Restart ke baad message dobara receive hota hai.

Result: Duplicate processing possible.

## 11.3 Exactly-Once

Exactly-once ka meaning clearly define karna zaroori hai.

Kafka transactional producer aur `read_committed` consumer ke through Kafka ke andar consume-process-produce workflows mein exactly-once semantics support kar sakta hai.

Lekin external database ya HTTP API side effects automatically exactly-once nahi ban jaate.

External system ke liye idempotency, transaction coordination ya suitable architecture required hoti hai.

## 11.4 Idempotent Consumer

Consumer ko duplicate event milne par same business effect repeat nahi hona chahiye.

Example:

`processed_events` table:

```sql
CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

Processing strategy:

```text
Receive Event
     |
     v
Start DB Transaction
     |
     v
Insert event_id
     |
     +---- Duplicate key?
     |         |
     |         +---- Yes -> Skip processing
     |
     v
Apply Business Change
     |
     v
Commit DB Transaction
     |
     v
Acknowledge / Commit Offset
```

Unique constraint aur business changes same database transaction mein hone chahiye.

Isse duplicate delivery ka business effect prevent karne mein help milti hai.

---

# 12. Spring Boot Kafka Integration

## 12.1 Recommended Application Structure

```text
order-service/
|
+-- src/main/java/com/example/order/
|   |
|   +-- config/
|   |   +-- KafkaProducerConfig.java
|   |   +-- KafkaConsumerConfig.java
|   |
|   +-- controller/
|   |   +-- OrderController.java
|   |
|   +-- producer/
|   |   +-- OrderEventProducer.java
|   |
|   +-- consumer/
|   |   +-- OrderEventConsumer.java
|   |
|   +-- service/
|   |   +-- OrderService.java
|   |
|   +-- event/
|   |   +-- OrderCreatedEvent.java
|   |
|   +-- exception/
|   |
|   +-- repository/
|
+-- src/main/resources/
|   +-- application.yml
|
+-- pom.xml
```

## 12.2 Application Properties

```yaml
app:
  kafka:
    topics:
      orders: orders
      payments: payments
      notifications: notifications
```

Topic names hardcode karne ke bajay configuration mein rakhna useful hai.

## 12.3 Controller

```java
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<Void> createOrder(
            @RequestBody CreateOrderRequest request) {

        orderService.createOrder(request);

        return ResponseEntity.accepted().build();
    }
}
```

Controller ko Kafka infrastructure details se separate rakho. Business operation service layer mein rahe.

## 12.4 Event DTO

```java
public record OrderCreatedEvent(
        UUID eventId,
        String orderId,
        String customerId,
        BigDecimal amount,
        Instant occurredAt
) {}
```

Events mein stable event identity, event type/version, aggregate identity aur timestamp maintain karna useful hota hai.

---

# 13. Error Handling, Retry and Dead Letter Topics

Original course mein `@RetryableTopic` aur DLT practical implementation cover hui thi.

## 13.1 Error Categories

| Error | Example | Typical Action |
|---|---|---|
| Transient | Temporary DB unavailable | Retry |
| Network | Connection timeout | Retry with backoff |
| Validation | Invalid payload | DLT / reject |
| Business | Invalid business state | Business-specific handling |
| Serialization | Invalid schema/payload | Quarantine / investigate |

Har exception ko blindly retry nahi karna chahiye.

## 13.2 Retry

Retry ka use temporary failure recover karne ke liye hota hai.

Example:

```text
Main Topic
    |
    v
Consumer
    |
    +---- Success -> Complete
    |
    +---- Failure
              |
              v
          Retry 1
              |
              v
          Retry 2
              |
              v
          Retry 3
              |
              v
             DLT
```

## 13.3 Exponential Backoff

Retry delay gradually increase ho sakti hai.

Example:

```text
Attempt 1 -> 1 second
Attempt 2 -> 2 seconds
Attempt 3 -> 4 seconds
Attempt 4 -> 8 seconds
```

Production mein maximum delay, maximum attempts aur retryable exceptions define karna chahiye.

## 13.4 Spring Kafka Retryable Topic

Illustrative example:

```java
@RetryableTopic(
    attempts = "4",
    backoff = @Backoff(
        delay = 1000,
        multiplier = 2.0,
        maxDelay = 10000
    )
)
@KafkaListener(
    topics = "orders",
    groupId = "order-service"
)
public void consume(OrderCreatedEvent event) {

    orderProcessor.process(event);
}
```

Exact annotation behavior aur generated retry topic naming Spring Kafka version ke according verify karna chahiye.

## 13.5 Dead Letter Topic

DLT failed messages ko separate topic mein store karta hai.

Example:

```text
orders
orders-retry-0
orders-retry-1
orders-retry-2
orders-dlt
```

DLT ka purpose failed message ko lose hone se bachana aur later investigation/reprocessing enable karna hai.

## 13.6 DLT Handler

```java
@DltHandler
public void handleDlt(OrderCreatedEvent event) {

    log.error(
        "Order event moved to DLT. orderId={}",
        event.orderId()
    );

    // Alerting / incident record / quarantine handling
}
```

## 13.7 Production Retry Rules

- Sirf retryable exceptions retry karo.
- Validation failures ko repeatedly retry mat karo.
- Retry count bounded rakho.
- Backoff configure karo.
- DLT monitoring and alerting rakho.
- Reprocessing procedure define karo.
- Duplicate processing prevent karo.
- Poison messages isolate karo.
- Retry topics ki retention and capacity plan karo.

**Important:** Retry topics se original partition ordering change ho sakti hai. Agar strict per-key order important hai, retry design carefully choose karo.

---

# 14. Transactional Outbox Pattern

Original course mein Order Service aur separate Outbox Puller Service ke through Outbox pattern implement kiya gaya tha.

Ye distributed systems ka important reliability pattern hai.

## 14.1 Dual Write Problem

Suppose Order Service ko:

1. PostgreSQL mein order save karna hai.
2. Kafka par `OrderCreated` event publish karna hai.

```text
Order Service
    |
    +----> PostgreSQL
    |
    +----> Kafka
```

Problem:

Database write successful ho sakti hai aur Kafka publish fail ho sakta hai.

Ya Kafka publish successful ho sakta hai aur database transaction rollback ho sakti hai.

Isse inconsistent state create ho sakti hai.

## 14.2 Outbox Solution

Business data aur event record same database transaction mein save kiye jaate hain.

```text
Order Service
      |
      v
Database Transaction
      |
      +----> orders table
      |
      +----> outbox_events table
```

Separate publisher outbox se events read karke Kafka par publish karta hai.

```text
Outbox Publisher
      |
      v
Outbox Table
      |
      v
Kafka
```

## 14.3 Outbox Table

```sql
CREATE TABLE outbox_events (

    id UUID PRIMARY KEY,

    aggregate_type VARCHAR(100) NOT NULL,

    aggregate_id VARCHAR(100) NOT NULL,

    event_type VARCHAR(150) NOT NULL,

    payload JSONB NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'PENDING',

    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    published_at TIMESTAMP,

    retry_count INTEGER NOT NULL DEFAULT 0
);
```

## 14.4 Order and Outbox Same Transaction

```java
@Transactional
public void createOrder(CreateOrderRequest request) {

    Order order = orderRepository.save(
        Order.create(request)
    );

    OrderCreatedEvent event =
        OrderCreatedEvent.from(order);

    outboxRepository.save(
        OutboxEvent.pending(event)
    );
}
```

Database transaction rollback hone par order aur outbox event dono rollback hone chahiye.

## 14.5 Outbox Publisher

Basic conceptual flow:

```text
Fetch Pending Events
       |
       v
Publish to Kafka
       |
       v
Wait for Broker Acknowledgement
       |
       v
Mark Event as PUBLISHED
```

Important: Kafka publish asynchronous ho sakta hai. Event ko `PUBLISHED` mark karne se pehle successful acknowledgement handle karna zaroori hai.

## 14.6 Duplicate Publication Problem

Scenario:

1. Outbox publisher event Kafka ko send karta hai.
2. Kafka acknowledgement mil jata hai.
3. Publisher `PUBLISHED` update karne se pehle crash ho jata hai.
4. Restart par same event dobara publish ho sakta hai.

Isliye Outbox automatically exactly-once delivery guarantee nahi deta.

Recommended solution:

- Unique event ID.
- Idempotent consumers.
- Database uniqueness constraint.
- Correct transaction handling.

## 14.7 Multiple Publisher Instances

Agar multiple publisher instances same pending rows fetch karte hain, to duplicate publishing ho sakti hai.

Possible approaches:

- Row locking.
- PostgreSQL `FOR UPDATE SKIP LOCKED`.
- Claim/lease-based processing.
- Publisher ownership.
- Carefully managed batch processing.

Example conceptual SQL:

```sql
SELECT *
FROM outbox_events
WHERE status = 'PENDING'
ORDER BY created_at
FOR UPDATE SKIP LOCKED
LIMIT 100;
```

Is query ko transaction aur lock lifecycle ke saath correctly implement karna hoga.

## 14.8 Retry and Backoff

Outbox event publish fail ho to:

- Retry count increment karo.
- Last error store karo.
- Backoff apply karo.
- Maximum retry policy define karo.
- Permanent failure ko alert/quarantine karo.

## 14.9 Event Ordering

Agar same order ke multiple events hain to unka order preserve karna important ho sakta hai.

Recommended:

- `aggregate_id` ko Kafka message key banao.
- Outbox mein aggregate version/sequence maintain karo.
- Same aggregate events ko deterministic order mein publish karo.
- Multiple publisher workers ke concurrency effects test karo.

## 14.10 Outbox Polling vs CDC

| Feature | Polling Publisher | CDC / Debezium |
|---|---|---|
| Mechanism | Application table poll karti hai | Database log changes capture hote hain |
| Setup | Relatively simple | More infrastructure |
| Latency | Poll interval dependent | Usually lower latency |
| Cleanup | Application responsibility | Connector and DB retention coordination |
| Scale | Polling/locking design required | Connector operational management required |

Debezium CDC advanced production option hai. Iske liye database log configuration, connector health, schema handling aur offset storage manage karna padta hai.

---

# 15. Kafka Transactions and Exactly-Once Processing

## 15.1 Kafka Transaction

Kafka transactions multiple Kafka records ko atomic unit ke roop mein publish karne ki capability deti hain.

Example:

```text
Input Topic
     |
     v
Consumer
     |
     v
Business Processing
     |
     v
Output Topic A
Output Topic B
```

Agar transaction abort hoti hai to transactional records committed consumers ko visible nahi hote.

## 15.2 Transactional Producer

Producer ko transaction ID prefix configure karna hota hai.

Illustrative Spring configuration:

```yaml
spring:
  kafka:
    producer:
      transaction-id-prefix: order-tx-${INSTANCE_ID}-
```

Transaction ID prefix instances ke across unique hona chahiye.

Exact Spring Boot and Spring Kafka configuration compatibility verify karo.

## 15.3 `read_committed`

Transactional messages consume karte waqt:

```yaml
spring:
  kafka:
    consumer:
      properties:
        isolation.level: read_committed
```

`read_committed` consumer committed transactional records hi read karta hai.

## 15.4 Important Limitation

Kafka transaction:

- Kafka input offsets and output records ko atomically coordinate kar sakta hai.
- PostgreSQL transaction aur Kafka transaction ko automatically ek distributed ACID transaction nahi banata.
- External REST API calls ko automatically exactly-once nahi banata.

Database + Kafka consistency ke liye Outbox pattern common solution hai.

---

# 16. Avro and Schema Registry

Original course ke final section mein Avro aur Schema Registry ka practical example cover hua tha.

## 16.1 Avro Kya Hai?

Apache Avro ek schema-based data serialization framework hai.

Producer aur consumer ke beech structured data ko compact binary format mein exchange karne ke liye use hota hai.

Example flow:

```text
Java Object
    |
    v
Avro Serializer
    |
    v
Binary Kafka Record
    |
    v
Avro Deserializer
    |
    v
Java Object
```

## 16.2 Why Avro?

Agar producer aur consumer JSON fields ko independently assume karte hain to data format changes compatibility issues create kar sakte hain.

Avro schema data structure define karta hai.

Benefits:

- Compact binary serialization.
- Explicit schema.
- Schema evolution support.
- Strongly defined data types.
- Generated Java classes.
- Schema Registry integration.

## 16.3 Avro Schema Example

File:

`src/main/avro/order-event.avsc`

```json
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.example.avro",
  "fields": [
    {
      "name": "orderId",
      "type": "string"
    },
    {
      "name": "customerId",
      "type": "string"
    },
    {
      "name": "amount",
      "type": "double"
    },
    {
      "name": "middleName",
      "type": ["null", "string"],
      "default": null
    }
  ]
}
```

`["null", "string"]` Avro union type hai.

Is example mein field null ya string ho sakti hai.

Default value reader compatibility ke liye important hoti hai.

## 16.4 Schema Registry

Schema Registry schemas ko store aur version manage karta hai.

```text
Producer
   |
   v
Avro Serializer
   |
   +------> Schema Registry
   |              |
   |              v
   |          Schema ID
   |
   v
Kafka Topic
   |
   v
Avro Deserializer
   |
   +------> Schema Registry
   |
   v
Consumer Object
```

Schema Registry:

- Schema store karta hai.
- Schema versions manage karta hai.
- Compatibility checks provide karta hai.
- Serializer/deserializer ko schema information available karata hai.

**Important correction:** Schema Registry Kafka broker ka part nahi hai. Ye separate service hai.

## 16.5 Schema Subject

Common default subject naming strategy:

```text
<topic>-value
<topic>-key
```

Example:

```text
orders-value
orders-key
```

Schema subject naming strategy configurable hoti hai. Record-based aur topic-record-based strategies bhi exist karti hain.

## 16.6 Schema ID

Confluent wire format mein schema identifier serialized message ke saath carry kiya jata hai.

Deserializer schema ID ke basis par required schema retrieve kar sakta hai.

Schema ID ko subject version number ke saath confuse nahi karna chahiye.

## 16.7 Maven Avro Plugin

Generated Java class use karne ke liye Maven Avro plugin configure kiya ja sakta hai.

Illustrative configuration:

```xml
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
                <sourceDirectory>
                    ${project.basedir}/src/main/avro
                </sourceDirectory>

                <outputDirectory>
                    ${project.build.directory}/generated-sources/avro
                </outputDirectory>
            </configuration>
        </execution>
    </executions>
</plugin>
```

Plugin aur Avro runtime version compatible rakho.

Generate classes:

```bash
mvn clean generate-sources
```

## 16.8 Avro Producer and Consumer

Producer:

```yaml
spring:
  kafka:
    producer:
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer

    properties:
      schema.registry.url: http://localhost:8081
```

Consumer:

```yaml
spring:
  kafka:
    consumer:
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer

      properties:
        schema.registry.url: http://localhost:8081
        specific.avro.reader: true
```

Confluent serializer/deserializer dependencies aur Schema Registry service required hain.

Exact dependency versions ko Kafka client, Spring Kafka aur Confluent Platform compatibility matrix ke according align karo.

---

# 17. Schema Evolution and Compatibility

## 17.1 Schema Evolution

Jab producer/consumer data structure change hota hai to schema version change ho sakta hai.

Example V1:

```json
{
  "type": "record",
  "name": "Customer",
  "fields": [
    {
      "name": "id",
      "type": "string"
    },
    {
      "name": "email",
      "type": "string"
    }
  ]
}
```

V2 mein optional field add:

```json
{
  "type": "record",
  "name": "Customer",
  "fields": [
    {
      "name": "id",
      "type": "string"
    },
    {
      "name": "email",
      "type": "string"
    },
    {
      "name": "middleName",
      "type": ["null", "string"],
      "default": null
    }
  ]
}
```

## 17.2 Backward Compatibility

New schema old data read kar sake.

Typical example:

- New consumer.
- Old producer data.

## 17.3 Forward Compatibility

Old schema new data read kar sake.

Typical example:

- Old consumer.
- New producer data.

## 17.4 Full Compatibility

Backward aur forward compatibility dono.

## 17.5 Compatibility Modes

| Mode | Meaning |
|---|---|
| BACKWARD | New reader old writer data read kar sake |
| BACKWARD_TRANSITIVE | New schema all previous versions ke saath backward compatible |
| FORWARD | Old reader new writer data read kar sake |
| FORWARD_TRANSITIVE | Old reader all newer versions ke saath compatible |
| FULL | Backward + Forward |
| FULL_TRANSITIVE | All previous versions ke saath backward + forward |
| NONE | Compatibility checks disabled |

Actual compatibility Avro schema resolution rules aur configured compatibility mode par depend karti hai.

## 17.6 Field Add Karna

New field add karte waqt reader compatibility ke liye suitable default important hota hai.

Example:

```json
{
  "name": "middleName",
  "type": ["null", "string"],
  "default": null
}
```

## 17.7 Field Remove Karna

Field removal ka compatibility impact reader/writer direction aur compatibility mode par depend karta hai.

Isliye production mein schema change ko test kiye bina deploy nahi karna chahiye.

## 17.8 Field Rename

Field rename automatically safe nahi hota.

Avro aliases kuch rename compatibility scenarios mein help kar sakte hain, lekin writer/reader resolution aur compatibility direction verify karni hogi.

## 17.9 Original Course Demo Ki Limitation

Course mein schema update ke baad producer aur consumer ko regenerated schema ke saath run kiya gaya.

Isse ye prove nahi hota ki already deployed old consumer new producer ke records ko correctly consume karega.

Proper testing:

```text
Test 1:
Old Producer -> New Consumer

Test 2:
New Producer -> Old Consumer

Test 3:
Old Data -> New Consumer

Test 4:
New Data -> Old Consumer
```

Schema compatibility ka actual test isi tarah independent producer aur consumer versions ke saath hona chahiye.

---

# 18. Kafka Integration Testing with Testcontainers

Original course mein Kafka Testcontainers ke through producer aur consumer integration testing cover hui thi.

## 18.1 Why Testcontainers?

Integration testing mein real Kafka behavior verify karna hota hai.

Testcontainers:

- Docker container start karta hai.
- Test ke liye Kafka broker provide karta hai.
- Dynamic bootstrap server provide karta hai.
- Test complete hone ke baad container lifecycle manage karta hai.

## 18.2 Dependencies

Example Maven dependencies:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-test</artifactId>
    <scope>test</scope>
</dependency>

<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>kafka</artifactId>
    <scope>test</scope>
</dependency>

<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>junit-jupiter</artifactId>
    <scope>test</scope>
</dependency>
```

Versions ko project ke Spring Boot aur Testcontainers versions ke saath compatible rakho.

## 18.3 Kafka Container Test

```java
@Testcontainers
@SpringBootTest
class OrderEventIntegrationTest {

    @Container
    static KafkaContainer kafka =
            new KafkaContainer(
                DockerImageName.parse(
                    "apache/kafka:<pinned-version>"
                )
            );

    @DynamicPropertySource
    static void kafkaProperties(
            DynamicPropertyRegistry registry) {

        registry.add(
            "spring.kafka.bootstrap-servers",
            kafka::getBootstrapServers
        );
    }

    @Test
    void kafkaContainerShouldStart() {

        assertTrue(kafka.isRunning());
    }
}
```

Testcontainers Kafka image compatibility ko current Testcontainers documentation ke saath verify karna zaroori hai. Agar selected Testcontainers version ka Kafka module kisi aur compatible image family ki expectation rakhta hai, to uske documented container API ka use karo.

## 18.4 Producer Testing

Verify:

- Producer message publish kar raha hai.
- Broker acknowledgement receive ho raha hai.
- Correct topic use ho raha hai.
- Key and payload correct hain.
- Serialization successful hai.

## 18.5 Consumer Testing

Verify:

- Consumer message receive kar raha hai.
- Correct group use ho raha hai.
- Deserialization successful hai.
- Business logic execute ho rahi hai.
- Database state expected hai.

## 18.6 Important Testing Improvements

Original demo mein thread sleep/polling approach use hui thi.

Production-quality tests mein arbitrary sleep avoid karna better hai.

Prefer:

- Awaitility.
- Latches.
- Bounded polling.
- Deterministic assertions.
- Unique test event IDs.
- Isolated topics/groups.

Test cases:

1. Producer sends event.
2. Consumer receives event.
3. Invalid payload handling.
4. Retry behavior.
5. DLT routing.
6. Duplicate event processing.
7. Consumer restart.
8. Offset behavior.
9. Schema compatibility.
10. Transaction rollback.

---

# 19. Kafka Security

Production Kafka cluster ko secure karna zaroori hai.

## 19.1 Security Layers

| Layer | Purpose |
|---|---|
| TLS | Network encryption |
| SASL | Client authentication |
| ACL | Authorization |
| Secret Management | Credentials protection |
| Schema Registry Security | Schema service protection |

## 19.2 TLS

TLS broker aur client ke beech communication encrypt karta hai.

Benefits:

- Network traffic confidentiality.
- Server identity verification.
- Certificate-based trust.

## 19.3 SASL

SASL authentication mechanism provide karta hai.

Common mechanisms:

- SASL/SCRAM.
- SASL/PLAIN.
- SASL/OAUTHBEARER.

Mechanism selection environment and identity provider ke according honi chahiye.

## 19.4 ACL

ACL control karta hai kaun:

- Topic read kar sakta hai.
- Topic write kar sakta hai.
- Consumer group access kar sakta hai.
- Cluster operations perform kar sakta hai.

Example policy:

```text
Order Service:
  WRITE -> orders topic

Payment Service:
  READ -> orders topic
  WRITE -> payments topic

Notification Service:
  READ -> notifications topic
```

Least privilege principle follow karo.

## 19.5 Security Checklist

- Plaintext credentials source code mein mat rakho.
- TLS configure karo.
- Authentication enable karo.
- ACL least privilege rakho.
- Secret manager use karo.
- Certificate expiry monitor karo.
- Schema Registry ko bhi secure karo.
- Credentials rotation plan maintain karo.

---

# 20. Kafka Monitoring and Observability

Production Kafka ko monitor kiye bina operate karna risky hai.

## 20.1 Important Metrics

| Metric | Meaning |
|---|---|
| Consumer Lag | Consumer processing backlog |
| Under Replicated Partitions | Replication health issue |
| Offline Partitions | No available leader |
| Request Latency | Broker/client latency |
| Produce Rate | Message publishing throughput |
| Fetch Rate | Consumer fetch throughput |
| Bytes In/Out | Network throughput |
| Failed Requests | Errors |
| ISR Shrink/Expand | Replication health changes |

## 20.2 Consumer Lag

Consumer lag high hone ke possible reasons:

- Consumer processing slow.
- Database query slow.
- External API slow.
- Insufficient consumer instances.
- Partition count low.
- Rebalancing.
- Frequent exceptions.
- Retry storm.

## 20.3 Monitoring Architecture

```text
Kafka Brokers
      |
      v
Metrics Exporter / JMX
      |
      v
Prometheus
      |
      v
Grafana
      |
      v
Alerts
```

Logs ke liye Loki ya centralized logging platform use kiya ja sakta hai.

Tracing ke liye OpenTelemetry instrumentation useful hai.

## 20.4 Alert Examples

- Consumer lag continuously increasing.
- Offline partition count greater than zero.
- Under-replicated partitions present.
- Broker unavailable.
- DLT message count increasing.
- Outbox pending events growing.
- Producer error rate increasing.
- Schema Registry unavailable.

Alert thresholds workload and SLO ke basis par decide karo.

## 20.5 Correlation and Tracing

Har business event ke saath useful metadata:

- eventId
- correlationId
- causationId
- traceId
- aggregateId

Sensitive personal data ko logs aur Kafka headers mein blindly expose mat karo.

---

# 21. Kafka Performance Tuning

Performance tuning measurement-based honi chahiye.

## 21.1 Producer Tuning

Important parameters:

- `batch.size`
- `linger.ms`
- `compression.type`
- `buffer.memory`
- `acks`
- `max.in.flight.requests.per.connection`
- `delivery.timeout.ms`

## 21.2 Consumer Tuning

Important parameters:

- `max.poll.records`
- `max.poll.interval.ms`
- `session.timeout.ms`
- `heartbeat.interval.ms`
- `fetch.min.bytes`
- `fetch.max.wait.ms`
- `max.partition.fetch.bytes`

## 21.3 Broker Tuning

Important areas:

- Heap and memory.
- Disk throughput.
- Network throughput.
- Partition count.
- Replication traffic.
- Retention.
- Segment size.
- Request handlers.
- Page cache.

## 21.4 Bottleneck Identification

```text
Producer
   |
   v
Kafka Broker
   |
   v
Consumer
   |
   v
Database
```

Agar consumer lag badh raha hai to directly consumer instances increase karna correct solution nahi ho sakta.

Pehle identify karo:

- Kafka fetch slow hai?
- Deserialization slow hai?
- Business processing slow hai?
- DB connection pool exhausted hai?
- Downstream API slow hai?
- Retry repeatedly execute ho rahi hai?

---

# 22. Kafka Production Deployment

## 22.1 Production Cluster Design

Production cluster mein generally multiple brokers aur independent failure domains consider kiye jaate hain.

Example conceptual architecture:

```text
              Application Services
                       |
                       v
                Kafka Bootstrap
                       |
          +------------+------------+
          |            |            |
          v            v            v
       Broker 1     Broker 2     Broker 3
          |            |            |
          +------------+------------+
                       |
                Replicated Topics
```

## 22.2 Availability Design

Consider:

- Multiple brokers.
- Replication factor.
- `min.insync.replicas`.
- Rack awareness.
- Controller quorum availability.
- Disk capacity.
- Network capacity.
- Backup and recovery strategy.

## 22.3 KRaft Production Considerations

- Controller quorum sizing.
- Controller availability.
- Metadata backup/recovery procedures.
- Broker/controller role placement.
- Supported Kafka version.
- Rolling upgrade procedure.

## 22.4 Storage and Retention

Kafka data disk par store karta hai.

Important settings:

- `retention.ms`
- `retention.bytes`
- `cleanup.policy`
- `segment.bytes`

Retention capacity planning ke liye:

```text
Required Storage ≈
Incoming Data Rate
× Retention Duration
× Replication Factor
```

Iske alawa overhead, growth, segment files aur operational headroom include karo.

## 22.5 Log Compaction

Log compaction key-based latest state retain karne ke liye use hoti hai.

Example:

```text
Key: PRODUCT-101

Offset 1 -> Price 100
Offset 2 -> Price 120
Offset 3 -> Price 150
```

Compaction eventually older values remove kar sakti hai, jisse latest value available rahe.

Tombstone records deletion indicate karne ke liye use ho sakte hain.

**Important:** Compaction immediate deletion nahi hai. Ye background cleanup process hai.

## 22.6 Deployment Checklist

- Kafka version pinned.
- Capacity planned.
- Replication configured.
- Security enabled.
- ACL configured.
- Metrics available.
- Logs centralized.
- Alerts configured.
- Disk monitoring.
- Upgrade runbook.
- Backup/recovery runbook.
- Incident response process.

---

# 23. Production Architecture

Ab tak ke concepts ko ek end-to-end architecture mein combine karte hain.

## 23.1 E-commerce Order Architecture

```text
                   Client
                     |
                     v
               API Gateway
                     |
                     v
                Order Service
                     |
              PostgreSQL DB
                     |
             Database Transaction
                     |
          +----------+----------+
          |                     |
          v                     v
      orders table         outbox_events
                                |
                                v
                         Outbox Publisher
                                |
                                v
                         Kafka Cluster
                                |
          +---------------------+--------------------+
          |                     |                    |
          v                     v                    v
    Payment Group        Inventory Group      Notification Group
          |                     |                    |
          v                     v                    v
    Payment DB            Inventory DB          Notification
          |                     |                    |
          v                     v                    v
    Payment Event         Stock Event           Email/SMS
          |
          v
    Kafka payments topic
```

## 23.2 Event Contract

Example `OrderCreated`:

```json
{
  "eventId": "b9c72a72-1111-4444-8888-123456789000",
  "eventType": "OrderCreated",
  "eventVersion": 1,
  "aggregateId": "ORDER-101",
  "occurredAt": "2026-12-20T10:30:00Z",
  "correlationId": "corr-123",
  "payload": {
    "orderId": "ORDER-101",
    "customerId": "CUSTOMER-101",
    "amount": 2500.00
  }
}
```

## 23.3 Production Design Principles

1. Database write and event intent same transaction mein.
2. Kafka publication asynchronous.
3. Event ID unique.
4. Consumers idempotent.
5. Retry bounded.
6. DLT monitored.
7. Schema versioned.
8. Message key business ordering ke according.
9. Consumer lag monitored.
10. Security enabled.
11. Failure scenarios tested.
12. Reprocessing runbook available.

---

# 24. Failure Scenarios and Troubleshooting

| Scenario | Possible Cause | Recommended Investigation |
|---|---|---|
| Producer unable to connect | Wrong bootstrap address | Listener and network check |
| Consumer receives no data | Wrong topic/group/offset | Group and topic describe |
| Consumer lag increasing | Slow processing | DB, API, CPU, partition count |
| Duplicate event | At-least-once delivery | Idempotency check |
| Message goes to DLT | Permanent processing failure | DLT payload and exception |
| Broker unavailable | Broker/network failure | Cluster health and logs |
| Under-replicated partitions | Replica lag | ISR and broker health |
| Serialization error | Schema/type mismatch | Schema Registry and payload |
| Schema registration rejected | Compatibility failure | Subject compatibility mode |
| Repeated rebalancing | Consumer instability | Poll, heartbeat and session settings |
| Outbox rows stuck | Publisher failure | Retry status and publisher logs |
| Duplicate outbox publish | Crash before status update | Event ID and consumer idempotency |

## 24.1 Producer Failure

Check:

```bash
docker compose ps

docker compose logs kafka
```

Application side:

- Bootstrap server.
- DNS.
- Advertised listeners.
- Authentication.
- Serializer.
- Broker health.

## 24.2 Consumer Failure

Check:

- Correct group ID.
- Correct topic.
- Committed offset.
- Consumer assignment.
- Deserialization.
- Listener exceptions.
- Poll interval.
- Lag.

## 24.3 DLT Failure

Check:

- Original topic.
- Retry attempt count.
- Exception.
- Payload.
- DLT consumer.
- Reprocessing safety.

## 24.4 Outbox Failure

Check:

- Pending row count.
- Retry count.
- Last exception.
- Publisher health.
- Database locks.
- Kafka acknowledgement.
- Event ID duplication.

---

# 25. Hands-on Implementation Roadmap

Theory ke baad ek single practical project mein concepts implement karenge.

## 25.1 Project: Order Event Processing System

Technology:

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot |
| Messaging | Apache Kafka |
| Database | PostgreSQL |
| Serialization | JSON initially, then Avro |
| Schema Management | Schema Registry |
| Infrastructure | Docker Compose |
| Testing | JUnit 5, Testcontainers |
| Monitoring | Prometheus and Grafana |
| Logging | SLF4J and centralized logging |

## 25.2 Suggested Project Structure

```text
kafka-production-lab/
|
+-- docker/
|   +-- docker-compose.yml
|
+-- order-service/
|
+-- payment-service/
|
+-- inventory-service/
|
+-- notification-service/
|
+-- schema-registry/
|
+-- integration-tests/
|
+-- docs/
|
+-- README.md
```

## 25.3 Practical Milestones

| # | Task | Expected Verification |
|---:|---|---|
| 1 | Kafka local setup | Broker healthy |
| 2 | Create topics | Partitions visible |
| 3 | CLI producer/consumer | Message received |
| 4 | Spring Boot producer | Broker acknowledgement |
| 5 | Spring Boot consumer | Event processed |
| 6 | Message key | Same key routing verified |
| 7 | Consumer group | Partition assignment verified |
| 8 | Multiple consumers | Parallelism tested |
| 9 | Offset management | Restart/replay tested |
| 10 | Retry and backoff | Temporary failure recovered |
| 11 | DLT | Permanent failure routed |
| 12 | Idempotent consumer | Duplicate business effect prevented |
| 13 | Outbox | DB and event intent atomic |
| 14 | Multiple Outbox workers | No unsafe duplicate claiming |
| 15 | Kafka transactions | Transaction behavior verified |
| 16 | Avro | Serialization and deserialization |
| 17 | Schema Registry | Schema registered |
| 18 | Schema evolution | Old/new compatibility tests |
| 19 | Testcontainers | Producer and consumer tests |
| 20 | Security | Auth and ACL verified |
| 21 | Monitoring | Lag and broker metrics visible |
| 22 | Failure simulation | Recovery verified |

---

# 26. Production Readiness Checklist

Production-ready ka matlab sirf application successfully message send/receive kar rahi hai, itna nahi hai.

## 26.1 Architecture

- [ ] Kafka cluster topology designed.
- [ ] Broker count selected.
- [ ] KRaft quorum designed.
- [ ] Replication factor selected.
- [ ] Partition count justified.
- [ ] Message key strategy defined.
- [ ] Ordering requirements documented.

## 26.2 Producer

- [ ] `acks` configured.
- [ ] Idempotence enabled where appropriate.
- [ ] Retry policy configured.
- [ ] Delivery timeout configured.
- [ ] Batching tuned.
- [ ] Compression tested.
- [ ] Publish acknowledgement handled.
- [ ] Failed publish handling implemented.

## 26.3 Consumer

- [ ] Group IDs defined.
- [ ] Offset strategy defined.
- [ ] Manual/auto commit behavior tested.
- [ ] Rebalancing tested.
- [ ] Poll settings tuned.
- [ ] Idempotent processing implemented.
- [ ] Consumer lag monitored.

## 26.4 Reliability

- [ ] Retry policy bounded.
- [ ] Backoff configured.
- [ ] DLT configured.
- [ ] Poison message handling defined.
- [ ] Duplicate delivery tested.
- [ ] Reprocessing runbook documented.
- [ ] Outbox implemented where needed.
- [ ] Outbox concurrency handled.
- [ ] Outbox cleanup strategy defined.

## 26.5 Schema

- [ ] Schema Registry configured.
- [ ] Schema subject naming strategy selected.
- [ ] Compatibility mode selected.
- [ ] Schema evolution tested.
- [ ] Old/new consumer compatibility tested.
- [ ] Schema registration secured.

## 26.6 Security

- [ ] TLS configured.
- [ ] SASL authentication configured.
- [ ] ACL configured.
- [ ] Secrets externalized.
- [ ] Least privilege applied.
- [ ] Certificate rotation planned.

## 26.7 Observability

- [ ] Broker metrics.
- [ ] Consumer lag metrics.
- [ ] Producer failure metrics.
- [ ] DLT metrics.
- [ ] Outbox pending count.
- [ ] Centralized logs.
- [ ] Correlation IDs.
- [ ] Distributed tracing.
- [ ] Alerts and dashboards.

## 26.8 Testing and Operations

- [ ] Producer integration tests.
- [ ] Consumer integration tests.
- [ ] Retry and DLT tests.
- [ ] Duplicate processing tests.
- [ ] Schema compatibility tests.
- [ ] Failure recovery tests.
- [ ] Load testing.
- [ ] Rolling upgrade plan.
- [ ] Disaster recovery plan.
- [ ] Operational runbooks.

---

# 27. Interview Questions

## Fundamentals

**Q1. What is Apache Kafka?**

Kafka is a distributed event streaming platform used to publish, store and consume event records.

**Q2. What is a Kafka broker?**

A Kafka broker is a server that stores and serves topic partitions.

**Q3. What is a topic?**

A topic is a logical category of records.

**Q4. What is a partition?**

A partition is an ordered append-only log within a topic.

**Q5. What is an offset?**

An offset identifies a record's position inside a partition.

## Architecture

**Q6. What is ISR?**

ISR means In-Sync Replicas. It represents replicas sufficiently synchronized with the partition leader.

**Q7. What happens when a leader broker fails?**

Kafka can elect an eligible in-sync replica as the new leader, depending on cluster state and election configuration.

**Q8. What is the difference between ZooKeeper and KRaft?**

ZooKeeper is the legacy external metadata coordination architecture. KRaft uses Kafka's native Raft-based metadata quorum.

**Q9. Does Kafka guarantee global ordering?**

No. Kafka guarantees ordering within a partition.

## Producer

**Q10. What is the purpose of `acks=all`?**

It waits for acknowledgement from the required in-sync replicas.

**Q11. What is idempotent producer?**

It prevents duplicate writes caused by producer retries within the supported producer session semantics.

**Q12. What is a message key?**

A key is used for record identification and partition routing. It can help preserve related events in the same partition.

## Consumer

**Q13. What is a consumer group?**

A logical group of consumers sharing partition assignments.

**Q14. Can two consumers in one group read the same partition simultaneously?**

Under a normal group assignment, one partition is assigned to one consumer at a time.

**Q15. What is consumer lag?**

The difference between the partition's log end position and the consumer's committed/current position, depending on the metric definition.

**Q16. What is rebalancing?**

Reassignment of partitions when group membership or subscription changes.

## Reliability

**Q17. What is at-least-once delivery?**

A message may be processed more than once, so duplicate handling is necessary.

**Q18. What is an idempotent consumer?**

A consumer that produces the same business result even if the same event is delivered multiple times.

**Q19. Why is DLT used?**

To isolate messages that could not be successfully processed after the configured retry policy.

**Q20. Does Outbox guarantee exactly-once Kafka delivery?**

No. It makes the database business change and event intent atomic. Duplicate publication can still occur, so consumers should be idempotent.

**Q21. What is CDC?**

Change Data Capture captures database changes, often from transaction logs, to publish or process changes without application-level polling.

## Schema and Testing

**Q22. What is Avro?**

A schema-based serialization framework used to encode structured data.

**Q23. What is Schema Registry?**

A service for storing, versioning and validating schemas.

**Q24. What is schema evolution?**

Changing data structure while managing compatibility between producers and consumers.

**Q25. Why use Testcontainers?**

To run realistic infrastructure such as Kafka in automated integration tests.

---

# 28. Quick Revision Cheat Sheet

| Concept | Quick Meaning |
|---|---|
| Broker | Kafka server |
| Cluster | Group of Kafka brokers |
| Topic | Logical record category |
| Partition | Ordered log |
| Offset | Record position |
| Producer | Publishes records |
| Consumer | Reads records |
| Consumer Group | Consumers sharing partitions |
| Leader | Handles partition client requests |
| Follower | Replicates leader data |
| ISR | In-sync replicas |
| Replication Factor | Total partition copies |
| `acks=all` | Wait for required ISR acknowledgement |
| Idempotent Producer | Prevents retry duplicates under producer semantics |
| Consumer Lag | Processing backlog |
| Rebalancing | Partition reassignment |
| DLT | Failed-message destination |
| Outbox | Atomic DB state + event intent |
| CDC | Database change capture |
| Avro | Schema-based serialization |
| Schema Registry | Schema storage and compatibility |
| KRaft | Kafka-native metadata quorum |
| Testcontainers | Real infrastructure for tests |

## Important Production Distinctions

| Confusion | Correct Understanding |
|---|---|
| Kafka is just a queue | Kafka is a distributed event streaming platform |
| Topic has one offset | Every partition has its own offsets |
| Ordering is global | Ordering is partition-level |
| More consumers always improve throughput | Parallelism is limited by partition assignment and workload |
| Producer retry means no duplicates anywhere | Producer idempotence has a narrower scope |
| DLT means message is processed | DLT means normal processing failed and message was routed |
| Outbox means exactly once | Outbox provides atomic event intent; duplicates remain possible |
| Schema Registry stores Kafka messages | It stores schemas, not the complete business event stream |
| Kafka transaction covers PostgreSQL | Kafka transaction does not automatically include external DB transactions |

---

# 29. References

Official documentation ko primary source rakho:

1. [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
2. [Apache Kafka Quickstart](https://kafka.apache.org/quickstart)
3. [Kafka Producer Configuration](https://kafka.apache.org/documentation/#producerconfigs)
4. [Kafka Consumer Configuration](https://kafka.apache.org/documentation/#consumerconfigs)
5. [Kafka Operations](https://kafka.apache.org/documentation/#operations)
6. [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/reference/)
7. [Spring Boot Kafka Configuration](https://docs.spring.io/spring-boot/reference/messaging/kafka.html)
8. [Apache Avro Documentation](https://avro.apache.org/docs/)
9. [Confluent Schema Registry Documentation](https://docs.confluent.io/platform/current/schema-registry/index.html)
10. [Confluent Schema Evolution](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
11. [Testcontainers Kafka Module](https://java.testcontainers.org/modules/kafka/)
12. [Debezium Documentation](https://debezium.io/documentation/)

---

# Final Learning Principle

Kafka ko production mein use karne ke liye sirf Producer aur Consumer banana sufficient nahi hai.

Ek reliable Kafka-based system mein ye complete flow samajhna zaroori hai:

```text
Business Request
      |
      v
Database Transaction
      |
      v
Transactional Outbox
      |
      v
Kafka Producer
      |
      v
Kafka Broker Cluster
      |
      v
Partition and Replication
      |
      v
Consumer Group
      |
      v
Retry / Idempotency / DLT
      |
      v
Business Database
      |
      v
Monitoring and Alerting
```

**Golden Rules:**

1. Message key aur partition strategy consciously design karo.
2. Producer acknowledgement ko correctly handle karo.
3. Consumer processing ko idempotent banao.
4. Offset commit ko business processing ke saath coordinate karo.
5. Retry bounded rakho.
6. DLT ko monitor aur reprocess karne ka procedure rakho.
7. Database + Kafka dual-write problem ko samjho aur Outbox/CDC consider karo.
8. Schema changes ko compatibility tests ke bina deploy mat karo.
9. Security, monitoring aur failure recovery ko architecture ka part banao.
10. Production readiness ko load testing, failure testing aur operational verification se prove karo.

**Is document ka target:** Kafka ke fundamentals se lekar Spring Boot integration, reliability patterns aur production operations tak ek continuous learning path provide karna.
