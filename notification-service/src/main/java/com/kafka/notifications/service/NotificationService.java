package com.kafka.notifications.service;

import com.kafka.notifications.model.NotificationResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final EmailService emailService;

    @Value("${notification.retry.max-attempts:3}")
    private int maxRetryAttempts;

    /**
     * Process order notification with retry mechanism
     */
    @Retryable(retryFor = {
            Exception.class }, maxAttempts = 3, backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 30000))
    public NotificationResult processOrderNotification(String customerId, String orderId, double totalAmount) {
        log.info("Processing notification for customer: {} and order: {}", customerId, orderId);

        try {
            // Send email notification
            NotificationResult emailResult = emailService.sendOrderConfirmationEmail(customerId, orderId, totalAmount);

            if (emailResult.getStatus() == NotificationResult.NotificationStatus.FAILED) {
                throw new RuntimeException("Email notification failed: " + emailResult.getErrorMessage());
            }

            // Optionally send SMS notification
            // NotificationResult smsResult =
            // emailService.sendOrderConfirmationSms(customerId, orderId);

            log.info("Successfully processed notification for customer: {} and order: {}", customerId, orderId);
            return emailResult;

        } catch (Exception e) {
            log.error("Failed to process notification for customer: {} and order: {} - Error: {}",
                    customerId, orderId, e.getMessage());
            throw e; // Re-throw for retry mechanism
        }
    }

    /**
     * Process notification without retry (for DLQ processing)
     */
    public NotificationResult processOrderNotificationNoRetry(String customerId, String orderId, double totalAmount) {
        log.info("Processing DLQ notification for customer: {} and order: {}", customerId, orderId);

        try {
            return emailService.sendOrderConfirmationEmail(customerId, orderId, totalAmount);
        } catch (Exception e) {
            log.error("Failed to process DLQ notification for customer: {} and order: {} - Error: {}",
                    customerId, orderId, e.getMessage());

            return NotificationResult.builder()
                    .orderId(orderId)
                    .customerId(customerId)
                    .status(NotificationResult.NotificationStatus.FAILED)
                    .errorMessage(e.getMessage())
                    .build();
        }
    }
}
