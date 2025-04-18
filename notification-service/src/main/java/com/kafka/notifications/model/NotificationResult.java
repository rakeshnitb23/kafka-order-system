package com.kafka.notifications.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationResult {

    private String notificationId;
    private String orderId;
    private String customerId;
    private NotificationStatus status;
    private String message;
    private LocalDateTime sentAt;
    private int retryCount;
    private String errorMessage;

    public enum NotificationStatus {
        PENDING,
        SENT,
        FAILED,
        RETRY
    }
}
