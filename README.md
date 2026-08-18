# Spring Boot Kafka Order & Notification Microservices

## Project Overview

This project demonstrates event-driven communication between two Spring Boot microservices using Apache Kafka.

The application contains:

- **Order Service** – receives an order request and publishes an `OrderEvent` to Kafka.
- **Apache Kafka** – acts as the message broker between the services.
- **Notification Service** – consumes the order event and processes the notification.
- **Docker** – runs the Kafka broker locally.
- **Spring Boot Actuator** – provides application health and monitoring endpoints.

The main purpose of this project is to understand asynchronous communication between microservices using Kafka.

---

## Architecture

```text
                HTTP POST
                   |
                   v
             Order Service
              Port 8088
                   |
                   |
             Kafka Producer
                   |
                   v
          +-------------------+
          |   Apache Kafka    |
          |                   |
          | Topic:            |
          | order-created     |
          +-------------------+
                   |
                   |
             Kafka Consumer
                   |
                   v
        Notification Service
              Port 8082
                   |
                   v
        Notification Processing
```

---

## Technologies Used

- Java 17
- Spring Boot
- Spring Kafka
- Apache Kafka
- Docker
- REST API
- Maven
- Lombok
- Spring Boot Actuator
- Postman
- Eclipse IDE

---

# Project Flow

When a client creates an order:

```text
Postman
   |
   | POST /api/orders
   v
OrderController
   |
   v
OrderProducer
   |
   | KafkaTemplate.send()
   v
Kafka Topic
order-created
   |
   v
NotificationConsumer
   |
   v
Notification Service
```

The Order Service does not directly call the Notification Service.

Instead, it publishes an event to Kafka.

The Notification Service listens for that event independently.

This creates **loosely coupled, asynchronous communication** between the services.

---

# 1. Order Service

The Order Service accepts order information through a REST API.

Example request:

```http
POST http://localhost:8088/api/orders
```

Example JSON:

```json
{
  "orderId": 103,
  "productName": "iPhone",
  "quantity": 2,
  "price": 1800.0,
  "customerName": "Nithya"
}
```

Example response:

```text
Order event published successfully
```

---

## OrderEvent

The event represents the information transferred through Kafka.

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private Long orderId;
    private String productName;
    private Integer quantity;
    private Double price;
    private String customerName;
}
```

---

## Kafka Producer

The producer publishes `OrderEvent` messages to the Kafka topic.

```java
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public void sendOrder(OrderEvent orderEvent) {

        kafkaTemplate.send("order-created", orderEvent);

        System.out.println(
            "Order event sent to Kafka: " + orderEvent
        );
    }
}
```

KafkaTemplate is provided by Spring Kafka and is used to send messages to Kafka.

---

## Order Controller

```java
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducer orderProducer;

    @PostMapping
    public ResponseEntity<String> createOrder(
            @RequestBody OrderEvent orderEvent) {

        orderProducer.sendOrder(orderEvent);

        return ResponseEntity.ok(
            "Order event published successfully"
        );
    }
}
```

---

# 2. Kafka Broker

Apache Kafka works as the message broker between the Order Service and Notification Service.

The topic used in this project is:

```text
order-created
```

The producer publishes messages to this topic.

The consumer subscribes to the same topic.

---

# Why Kafka?

Without Kafka, Order Service might directly call Notification Service:

```text
Order Service
      |
      | REST API
      v
Notification Service
```

This creates tighter coupling.

If Notification Service becomes unavailable, the Order Service request may also be affected.

With Kafka:

```text
Order Service
      |
      v
    Kafka
      |
      v
Notification Service
```

The producer and consumer are separated.

Kafka can retain events, and consumers process the events independently.

Benefits include:

- Asynchronous communication
- Loose coupling
- Better scalability
- Event-driven architecture
- High throughput
- Improved resilience between services
- Ability to add multiple consumers
- Message retention and replay

---

# 3. Notification Service

Notification Service listens to the `order-created` Kafka topic.

```java
@Service
public class NotificationConsumer {

    @KafkaListener(
        topics = "order-created",
        groupId = "notification-group"
    )
    public void consumeOrderEvent(OrderEvent orderEvent) {

        System.out.println("========== NEW ORDER ==========");
        System.out.println("Order ID      : " + orderEvent.getOrderId());
        System.out.println("Product       : " + orderEvent.getProductName());
        System.out.println("Quantity      : " + orderEvent.getQuantity());
        System.out.println("Price         : " + orderEvent.getPrice());
        System.out.println("Customer Name : " + orderEvent.getCustomerName());
        System.out.println("===============================");

        System.out.println(
            "Email notification sent successfully."
        );
    }
}
```

Example console output:

```text
========== NEW ORDER ==========
Order ID      : 103
Product       : iPhone
Quantity      : 2
Price         : 1800.0
Customer Name : Nithya
===============================
Email notification sent successfully.
```

In this learning project, the email notification is simulated using console output.

A production application could integrate an actual email, SMS, or push notification provider.

---

# Kafka Producer Configuration

Example `application.properties`:

```properties
spring.application.name=Order-Service
server.port=8088

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer

management.endpoints.web.exposure.include=health,info
```

The `JsonSerializer` converts the Java `OrderEvent` object into JSON data that Kafka can transmit.

---

# Kafka Consumer Configuration

Example Notification Service configuration:

```properties
spring.application.name=notification-service
server.port=8082

spring.kafka.bootstrap-servers=localhost:9092

spring.kafka.consumer.group-id=notification-group
spring.kafka.consumer.auto-offset-reset=earliest

spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer

spring.kafka.consumer.properties.spring.json.trusted.packages=*
spring.kafka.consumer.properties.spring.json.use.type.headers=false
spring.kafka.consumer.properties.spring.json.value.default.type=com.kafka.notification_service.Event.OrderEvent

management.endpoints.web.exposure.include=health,info
```

---

# Docker and Kafka

Kafka is run locally using Docker.

Check running containers:

```bash
docker ps
```

The Kafka port should be mapped similar to:

```text
0.0.0.0:9092->9092/tcp
```

Kafka is then accessible to the Spring Boot applications at:

```text
localhost:9092
```

Start the Docker Compose environment:

```bash
docker compose up -d
```

Check containers:

```bash
docker ps
```

Stop the environment:

```bash
docker compose down
```

---

# Spring Boot Actuator

Spring Boot Actuator is used for application monitoring and health checks.

Dependency:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

Configuration:

```properties
management.endpoints.web.exposure.include=health,info
```

Health endpoint:

```text
http://localhost:8088/actuator/health
```

Example:

```json
{
  "status": "UP"
}
```

---

# How to Run the Project

## Step 1 – Start Docker Desktop

Make sure Docker Desktop is running.

## Step 2 – Start Kafka

```bash
docker compose up -d
```

Verify:

```bash
docker ps
```

## Step 3 – Start Notification Service

Run:

```text
NotificationServiceApplication.java
```

## Step 4 – Start Order Service

Run:

```text
OrderServiceApplication.java
```

## Step 5 – Send an Order

Using Postman:

```http
POST http://localhost:8088/api/orders
```

Request:

```json
{
  "orderId": 103,
  "productName": "iPhone",
  "quantity": 2,
  "price": 1800.0,
  "customerName": "Nithya"
}
```

## Step 6 – Verify Order Service

The producer should display:

```text
Order event sent to Kafka
```

## Step 7 – Verify Notification Service

The consumer should receive and display the order information.

---

# Kafka Concepts Demonstrated

This project demonstrates several important Kafka concepts:

### Producer

Publishes messages/events to Kafka.

In this project:

```text
Order Service
```

is the producer.

### Consumer

Reads messages from Kafka.

In this project:

```text
Notification Service
```

is the consumer.

### Topic

A logical channel where Kafka stores events.

This project uses:

```text
order-created
```

### Consumer Group

Consumers can belong to a consumer group.

This project uses:

```text
notification-group
```

### Broker

The Kafka server responsible for receiving, storing, and delivering events.

Kafka is running locally through Docker on port:

```text
9092
```

---

# Error Handling Learned During Development

During development, some common Kafka issues were identified and resolved.

### Kafka connection issue

Example:

```text
Bootstrap broker localhost:9092 disconnected
```

Solution:

Verify Docker and Kafka:

```bash
docker ps
```

and make sure port `9092` is correctly published.

### Serialization issue

Java objects cannot be sent using `StringSerializer`.

For Java objects, configure:

```properties
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
```

### Deserialization / ClassNotFoundException

Producer and consumer may contain `OrderEvent` classes under different Java packages.

Kafka JSON type headers can cause the consumer to search for the producer's exact Java class.

For this project, the consumer is configured to use its local `OrderEvent` class.

```properties
spring.kafka.consumer.properties.spring.json.use.type.headers=false
```

and:

```properties
spring.kafka.consumer.properties.spring.json.value.default.type=com.kafka.notification_service.Event.OrderEvent
```

---

# What I Learned

Through this project I practiced:

- Creating Spring Boot microservices
- Creating REST APIs
- Apache Kafka fundamentals
- Producer and consumer architecture
- Kafka topics
- Consumer groups
- Event-driven architecture
- JSON serialization and deserialization
- KafkaTemplate
- `@KafkaListener`
- Docker and Kafka setup
- Spring Boot Actuator
- Postman API testing
- Troubleshooting Kafka connectivity
- Troubleshooting serialization issues
- Asynchronous communication between microservices

---

# Future Improvements

The project can be extended with:

- Inventory Service
- Payment Service
- Real email notifications
- Dead Letter Topic (DLT)
- Retry mechanism
- Global exception handling
- Kafka partitions
- Multiple consumers
- Database persistence
- Dockerizing both Spring Boot services
- Docker Compose for the complete system
- Unit and integration testing
- Kafka monitoring
- CI/CD using Jenkins
- AWS deployment

---

## Summary

This project demonstrates how Apache Kafka can be used with Spring Boot to implement event-driven microservices.

Instead of tightly coupling Order Service and Notification Service using synchronous REST calls, the Order Service publishes an event to Kafka.

The Notification Service consumes the event asynchronously.

```text
Order Service
     |
     | OrderEvent
     v
Apache Kafka
     |
     | order-created
     v
Notification Service
```

This architecture provides a foundation for building scalable, loosely coupled, event-driven microservice applications.
