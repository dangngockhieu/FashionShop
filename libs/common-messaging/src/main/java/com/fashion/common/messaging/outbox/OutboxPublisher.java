package com.fashion.common.messaging.outbox;

import com.fashion.common.messaging.envelope.MessageEnvelope;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;

@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.MANDATORY)
    public <T> OutboxEvent save(String topic, String messageKey, MessageEnvelope<T> envelope) {
        String serializedEnvelope = objectMapper.writeValueAsString(envelope);
        OutboxEvent event = OutboxEvent.builder()
                .messageId(envelope.messageId())
                .topic(topic)
                .messageKey(messageKey)
                .type(envelope.type())
                .payload(serializedEnvelope)
                .createdAt(Instant.now())
                .build();
        return outboxRepository.save(event);
    }
}
