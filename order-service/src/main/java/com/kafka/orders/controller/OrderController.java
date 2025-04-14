package com.kafka.orders.controller;

import com.kafka.events.OrderCreatedEvent;
import com.kafka.orders.exception.OrderException;
import com.kafka.orders.model.Order;
import com.kafka.orders.model.OrderRequest;
import com.kafka.orders.service.IdempotencyService;
import com.kafka.orders.service.OrderProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import jakarta.validation.Valid;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final OrderProducerService orderProducerService;
    private final IdempotencyService idempotencyService;

    @PostMapping
    public ResponseEntity<?> createOrder(
            @Valid @RequestBody OrderRequest orderRequest,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {

        try {
            // Generate idempotency key if not provided
            if (idempotencyKey == null || idempotencyKey.trim().isEmpty()) {
                idempotencyKey = UUID.randomUUID().toString();
            }

            // Check for duplicate request
            if (idempotencyService.isDuplicate(idempotencyKey)) {
                String existingOrderId = idempotencyService.getOrderId(idempotencyKey);
                log.info("Duplicate request detected for idempotency key: {}, returning existing order: {}",
                        idempotencyKey, existingOrderId);

                Map<String, Object> response = new HashMap<>();
                response.put("orderId", existingOrderId);
                response.put("status", "DUPLICATE_REQUEST");
                response.put("message", "Order already processed");

                return ResponseEntity.ok(response);
            }

            // Create order
            String orderId = UUID.randomUUID().toString();
            BigDecimal totalAmount = orderRequest.getPrice().multiply(BigDecimal.valueOf(orderRequest.getQuantity()));

            // Store idempotency key (expires in 24 hours)
            idempotencyService.storeKey(idempotencyKey, orderId, 24);

            // Create order entity (for potential persistence)
            Order order = Order.builder()
                    .id(orderId)
                    .customerId(orderRequest.getCustomerId())
                    .productId(orderRequest.getProductId())
                    .quantity(orderRequest.getQuantity())
                    .price(orderRequest.getPrice())
                    .totalAmount(totalAmount)
                    .status(Order.OrderStatus.PENDING)
                    .build();

            // Create and publish Kafka event
            OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId(orderRequest.getCustomerId())
                    .setProductId(orderRequest.getProductId())
                    .setQuantity(orderRequest.getQuantity())
                    .setPrice(orderRequest.getPrice().doubleValue())
                    .setTotalAmount(totalAmount.doubleValue())
                    .setOrderStatus("PENDING")
                    .setCreatedAt(Instant.now().toEpochMilli())
                    .setEventId(UUID.randomUUID().toString())
                    .setEventTimestamp(System.currentTimeMillis())
                    .build();

            // Publish event asynchronously
            orderProducerService.publishOrderCreatedEvent(event);

            log.info("Order created successfully: {}", orderId);

            // Return response
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", orderId);
            response.put("status", "CREATED");
            response.put("totalAmount", totalAmount);
            response.put("idempotencyKey", idempotencyKey);

            return ResponseEntity.status(HttpStatus.CREATED).body(response);

        } catch (Exception e) {
            log.error("Error creating order: {}", e.getMessage(), e);
            throw new OrderException("Failed to create order: " + e.getMessage(), e);
        }
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> status = new HashMap<>();
        status.put("status", "UP");
        status.put("service", "order-service");
        status.put("timestamp", LocalDateTime.now().toString());

        return ResponseEntity.ok(status);
    }
}
