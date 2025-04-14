package com.kafka.notifications.consumer;

import com.kafka.events.OrderCreatedEvent;
import com.kafka.notifications.model.NotificationResult;
import com.kafka.notifications.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "${kafka.topics.order-created}", groupId = "${spring.kafka.consumer.group-id}", containerFactory = "kafkaListenerContainerFactory")
    public void handleOrderCreatedEvent(
            @Payload OrderCreatedEvent orderEvent,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info("Received order created event - Order ID: {}, Customer ID: {}, Topic: {}, Partition: {}, Offset: {}",
                orderEvent.getOrderId(), orderEvent.getCustomerId(), topic, partition, offset);

        try {
            // Process the notification
            NotificationResult result = notificationService.processOrderNotification(
                    orderEvent.getCustomerId().toString(),
                    orderEvent.getOrderId().toString(),
                    orderEvent.getTotalAmount());

            if (result.getStatus() == NotificationResult.NotificationStatus.SENT) {
                log.info("Successfully processed notification for order: {} - Notification ID: {}",
                        orderEvent.getOrderId(), result.getNotificationId());

                // Acknowledge successful processing
                acknowledgment.acknowledge();
            } else {
                log.error("Failed to process notification for order: {} - Status: {}, Error: {}",
                        orderEvent.getOrderId(), result.getStatus(), result.getErrorMessage());

                // Don't acknowledge - let it retry or go to DLQ
                throw new RuntimeException("Notification processing failed: " + result.getErrorMessage());
            }

        } catch (Exception e) {
            log.error("Error processing order created event for order: {} - Error: {}",
                    orderEvent.getOrderId(), e.getMessage(), e);

            // Don't acknowledge - message will be retried or sent to DLQ
            throw e;
        }
    }
}
