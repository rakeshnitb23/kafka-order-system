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
public class DLQConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "${kafka.topics.order-created-dlq}", groupId = "${spring.kafka.consumer.group-id}-dlq", containerFactory = "dlqKafkaListenerContainerFactory")
    public void handleDLQOrderCreatedEvent(
            @Payload OrderCreatedEvent orderEvent,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.warn("Processing DLQ message - Order ID: {}, Customer ID: {}, Topic: {}, Partition: {}, Offset: {}",
                orderEvent.getOrderId(), orderEvent.getCustomerId(), topic, partition, offset);

        try {
            // Attempt to process the notification without retry
            NotificationResult result = notificationService.processOrderNotificationNoRetry(
                    orderEvent.getCustomerId().toString(),
                    orderEvent.getOrderId().toString(),
                    orderEvent.getTotalAmount());

            if (result.getStatus() == NotificationResult.NotificationStatus.SENT) {
                log.info("Successfully processed DLQ notification for order: {} - Notification ID: {}",
                        orderEvent.getOrderId(), result.getNotificationId());
            } else {
                log.error("Failed to process DLQ notification for order: {} - Status: {}, Error: {}",
                        orderEvent.getOrderId(), result.getStatus(), result.getErrorMessage());

                // Could implement alerting here for manual intervention
                sendAlertForFailedDLQMessage(orderEvent, result.getErrorMessage());
            }

            // Always acknowledge DLQ messages to prevent infinite reprocessing
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Critical error processing DLQ message for order: {} - Error: {}",
                    orderEvent.getOrderId(), e.getMessage(), e);

            // Send critical alert
            sendCriticalAlert(orderEvent, e.getMessage());

            // Acknowledge to prevent reprocessing
            acknowledgment.acknowledge();
        }
    }

    private void sendAlertForFailedDLQMessage(OrderCreatedEvent orderEvent, String errorMessage) {
        log.warn("ALERT: Failed to process DLQ message for order: {} - Customer: {} - Error: {}",
                orderEvent.getOrderId(), orderEvent.getCustomerId(), errorMessage);

        // In a real implementation, this would integrate with alerting systems like:
        // - PagerDuty
        // - Slack
        // - Email alerts
        // - Monitoring systems (Datadog, New Relic, etc.)
    }

    private void sendCriticalAlert(OrderCreatedEvent orderEvent, String errorMessage) {
        log.error("CRITICAL ALERT: Unable to process DLQ message for order: {} - Customer: {} - Error: {}",
                orderEvent.getOrderId(), orderEvent.getCustomerId(), errorMessage);

        // Critical alert implementation
        // This should trigger immediate attention as the message cannot be processed
    }
}
