package com.fashion.common.messaging.idempotency;

import lombok.RequiredArgsConstructor;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@RequiredArgsConstructor
public class IdempotentMessageHelper {

    private final ProcessedMessageRepository processedMessageRepository;

    /**
     * Marks a message as processed inside the caller's transaction.
     *
     * @return {@code true} if this is the first time the message is seen; {@code false} if duplicate.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryMarkProcessed(UUID messageId) {
        return processedMessageRepository.insertIfAbsent(messageId, Instant.now()) > 0;
    }
}
