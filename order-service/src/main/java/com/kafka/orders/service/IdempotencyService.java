package com.kafka.orders.service;

import com.kafka.orders.model.IdempotencyKey;
import com.kafka.orders.repository.IdempotencyRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    private final IdempotencyRepository idempotencyRepository;

    /**
     * Check if the given key exists and is not expired
     */
    public boolean isDuplicate(String key) {
        return idempotencyRepository.existsByKey(key);
    }

    /**
     * Store a new idempotency key with the associated order ID
     */
    @Transactional
    public void storeKey(String key, String orderId, int expirationHours) {
        if (idempotencyRepository.existsByKey(key)) {
            throw new IllegalArgumentException("Idempotency key already exists: " + key);
        }

        LocalDateTime expiresAt = LocalDateTime.now().plusHours(expirationHours);
        IdempotencyKey idempotencyKey = new IdempotencyKey(key, orderId, expiresAt);

        idempotencyRepository.save(idempotencyKey);
        log.debug("Stored idempotency key: {} for order: {}", key, orderId);
    }

    /**
     * Get the order ID associated with an idempotency key
     */
    public String getOrderId(String key) {
        IdempotencyKey idempotencyKey = idempotencyRepository.findByKey(key);
        return idempotencyKey != null ? idempotencyKey.getOrderId() : null;
    }

    /**
     * Clean up expired idempotency keys (runs every hour)
     */
    @Scheduled(fixedRate = 3600000) // 1 hour in milliseconds
    @Transactional
    public void cleanupExpiredKeys() {
        LocalDateTime now = LocalDateTime.now();
        idempotencyRepository.deleteExpiredKeys(now);
        log.debug("Cleaned up expired idempotency keys before: {}", now);
    }
}
