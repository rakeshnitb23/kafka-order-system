package com.kafka.orders.service;

import com.kafka.events.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderProducerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;

    public CompletableFuture<SendResult<String, Object>> publishOrderCreatedEvent(OrderCreatedEvent event) {
        String eventId = UUID.randomUUID().toString();

        // Set event metadata
        event.setEventId(eventId);
        event.setEventTimestamp(System.currentTimeMillis());

        log.info("Publishing order created event for order: {} to topic: {}",
                event.getOrderId(), orderCreatedTopic);

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(orderCreatedTopic,
                event.getOrderId().toString(), event);

        future.whenComplete((result, throwable) -> {
            if (throwable != null) {
                log.error("Failed to publish order created event for order: {} - Error: {}",
                        event.getOrderId(), throwable.getMessage(), throwable);
            } else {
                log.info("Successfully published order created event for order: {} to partition: {} with offset: {}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }
}
