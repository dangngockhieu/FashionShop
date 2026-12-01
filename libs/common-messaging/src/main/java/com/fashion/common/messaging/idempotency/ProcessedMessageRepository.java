package com.fashion.common.messaging.idempotency;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, UUID> {

    @Modifying
    @Query(value = "INSERT INTO processed_messages (message_id, processed_at) VALUES (:messageId, :processedAt) ON CONFLICT (message_id) DO NOTHING",
            nativeQuery = true)
    int insertIfAbsent(@Param("messageId") UUID messageId, @Param("processedAt") Instant processedAt);
}
