package com.kafka.orders.service;

import com.kafka.events.OrderCreatedEvent;
import com.kafka.orders.exception.OrderException;
import com.kafka.orders.model.Order;
import com.kafka.orders.model.OrderRequest;
import com.kafka.orders.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducerService orderProducerService;
    private final IdempotencyService idempotencyService;

    @Transactional
    public Order createOrder(OrderRequest orderRequest, String idempotencyKey) {
        // Check for idempotency
        if (idempotencyKey != null && idempotencyService.isDuplicate(idempotencyKey)) {
            String existingOrderId = idempotencyService.getOrderId(idempotencyKey);
            log.info("Duplicate request detected with key: {}. Returning existing order: {}",
                    idempotencyKey, existingOrderId);

            Order existingOrder = orderRepository.findById(existingOrderId).orElse(null);
            if (existingOrder != null) {
                return existingOrder;
            }
        }

        // Create new order
        String orderId = UUID.randomUUID().toString();
        BigDecimal totalAmount = orderRequest.getPrice().multiply(BigDecimal.valueOf(orderRequest.getQuantity()));

        Order order = Order.builder()
                .id(orderId)
                .customerId(orderRequest.getCustomerId())
                .productId(orderRequest.getProductId())
                .quantity(orderRequest.getQuantity())
                .price(orderRequest.getPrice())
                .totalAmount(totalAmount)
                .status(Order.OrderStatus.PENDING)
                .createdAt(LocalDateTime.now())
                .build();

        try {
            // Save order to database
            Order savedOrder = orderRepository.save(order);

            // Store idempotency key if provided
            if (idempotencyKey != null) {
                idempotencyService.storeKey(idempotencyKey, orderId, 24); // 24 hours expiration
            }

            // Create and publish Kafka event
            OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId(orderRequest.getCustomerId())
                    .setProductId(orderRequest.getProductId())
                    .setQuantity(orderRequest.getQuantity())
                    .setPrice(orderRequest.getPrice().doubleValue())
                    .setTotalAmount(totalAmount.doubleValue())
                    .setOrderStatus(Order.OrderStatus.PENDING.toString())
                    .setCreatedAt(System.currentTimeMillis())
                    .setEventId("") // Will be set by producer service
                    .setEventTimestamp(0L) // Will be set by producer service
                    .build();

            // Publish event asynchronously
            orderProducerService.publishOrderCreatedEvent(event)
                    .whenComplete((result, throwable) -> {
                        if (throwable != null) {
                            log.error("Failed to publish order event for order: {}", orderId, throwable);
                            // In a production system, you might want to implement compensation logic
                        } else {
                            log.info("Successfully published order event for order: {}", orderId);
                        }
                    });

            log.info("Successfully created order: {} for customer: {}", orderId, orderRequest.getCustomerId());
            return savedOrder;

        } catch (Exception e) {
            log.error("Failed to create order for customer: {} - Error: {}",
                    orderRequest.getCustomerId(), e.getMessage(), e);
            throw new OrderException("Failed to create order: " + e.getMessage(), e);
        }
    }

    public Order getOrderById(String orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderException("Order not found: " + orderId));
    }
}
