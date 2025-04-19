package com.kafka.notifications.service;

import com.kafka.notifications.model.NotificationResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;

@Service
@Slf4j
public class EmailService {

    /**
     * Simulates sending an email notification
     * In a real implementation, this would integrate with an email service provider
     */
    public NotificationResult sendOrderConfirmationEmail(String customerId, String orderId, double totalAmount) {
        String notificationId = UUID.randomUUID().toString();

        try {
            // Simulate email sending process
            log.info("Sending order confirmation email to customer: {} for order: {}", customerId, orderId);

            // Simulate potential failure (10% chance)
            if (Math.random() < 0.1) {
                throw new RuntimeException("Email service temporarily unavailable");
            }

            // Simulate network delay
            Thread.sleep(100 + (int) (Math.random() * 200)); // 100-300ms delay

            log.info("Successfully sent order confirmation email to customer: {} for order: {}", customerId, orderId);

            return NotificationResult.builder()
                    .notificationId(notificationId)
                    .orderId(orderId)
                    .customerId(customerId)
                    .status(NotificationResult.NotificationStatus.SENT)
                    .message(String.format("Order confirmation email sent for order %s (Total: $%.2f)", orderId,
                            totalAmount))
                    .sentAt(LocalDateTime.now())
                    .retryCount(0)
                    .build();

        } catch (Exception e) {
            log.error("Failed to send email to customer: {} for order: {} - Error: {}",
                    customerId, orderId, e.getMessage());

            return NotificationResult.builder()
                    .notificationId(notificationId)
                    .orderId(orderId)
                    .customerId(customerId)
                    .status(NotificationResult.NotificationStatus.FAILED)
                    .message("Failed to send order confirmation email")
                    .errorMessage(e.getMessage())
                    .sentAt(LocalDateTime.now())
                    .retryCount(0)
                    .build();
        }
    }

    /**
     * Sends SMS notification (placeholder implementation)
     */
    public NotificationResult sendOrderConfirmationSms(String customerId, String orderId) {
        String notificationId = UUID.randomUUID().toString();

        log.info("SMS notification would be sent to customer: {} for order: {}", customerId, orderId);

        return NotificationResult.builder()
                .notificationId(notificationId)
                .orderId(orderId)
                .customerId(customerId)
                .status(NotificationResult.NotificationStatus.SENT)
                .message("SMS notification sent")
                .sentAt(LocalDateTime.now())
                .retryCount(0)
                .build();
    }
}
