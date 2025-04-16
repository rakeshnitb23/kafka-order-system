# Kafka Order System

This project demonstrates a microservices architecture using Apache Kafka for event-driven communication between an Order Service and Notification Service.

## Architecture

The system consists of two main services:
- **Order Service**: Handles order creation and publishes order events to Kafka
- **Notification Service**: Consumes order events and sends notifications

## Features

- Event-driven architecture with Apache Kafka
- Avro schema for type-safe message serialization
- Idempotency handling to prevent duplicate processing
- Dead Letter Queue (DLQ) for failed message processing
- PostgreSQL for persistent storage
- Prometheus metrics integration
- Docker containerization

## Services

### Order Service
- REST API for creating orders
- Kafka producer for order events
- Idempotency service to prevent duplicate orders
- PostgreSQL database integration with Flyway migrations

### Notification Service
- Kafka consumer for order events
- Email notification service
- Dead Letter Queue consumer for handling failed messages
- Retry mechanisms with exponential backoff

## Technology Stack

- Java 17
- Spring Boot 3.2.0
- Apache Kafka
- Confluent Schema Registry
- Apache Avro
- PostgreSQL
- Flyway
- Docker
- Prometheus
- Lombok

## Getting Started

### Prerequisites
- Java 17
- Docker and Docker Compose
- Maven

### Running the Application

1. Start the infrastructure services:
```bash
docker-compose up -d
```

2. Build and run the order service:
```bash
cd order-service
mvn clean compile
mvn spring-boot:run
```

3. Build and run the notification service:
```bash
cd notification-service
mvn clean compile
mvn spring-boot:run
```

### Testing

Create an order via the REST API:
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "12345",
    "productId": "PROD-001",
    "quantity": 2,
    "price": 99.99
  }'
```

## Configuration

Both services support different profiles:
- `local`: For local development
- `docker`: For Docker environments

## Monitoring

- Health checks: `/actuator/health`
- Metrics: `/actuator/prometheus`
- Application info: `/actuator/info`
