package com.fashion.common.messaging.outbox;

import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@RequiredArgsConstructor
public class OutboxPoller {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EntityManager entityManager;
    private final OutboxProperties properties;

    @Scheduled(fixedDelayString = "${fashionshop.outbox.fixed-delay-ms:500}")
    @Transactional
    public void pollAndPublish() {
        Boolean acquired = (Boolean) entityManager
                .createNativeQuery("SELECT pg_try_advisory_xact_lock(:lockKey)")
                .setParameter("lockKey", properties.getLockKey())
                .getSingleResult();

        if (!Boolean.TRUE.equals(acquired)) {
            return;
        }

        List<OutboxEvent> batch = outboxRepository.findUnpublished(PageRequest.of(0, properties.getBatchSize()));
        if (batch.isEmpty()) {
            return;
        }

        for (OutboxEvent event : batch) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getMessageKey(), event.getPayload())
                        .get(properties.getKafkaSendTimeoutSeconds(), TimeUnit.SECONDS);
                event.setPublishedAt(Instant.now());
                outboxRepository.save(event);
            } catch (Exception ex) {
                log.error("Failed to publish outbox event id={} topic={} key={}, stopping batch to preserve ordering",
                        event.getId(), event.getTopic(), event.getMessageKey(), ex);
                break;
            }
        }
    }

    @Scheduled(cron = "0 0 3 * * *")
    @Transactional
    public void cleanupPublishedEvents() {
        Instant cutoff = Instant.now().minus(properties.getRetentionDays(), ChronoUnit.DAYS);
        int deleted = outboxRepository.deletePublishedBefore(cutoff);
        if (deleted > 0) {
            log.info("Cleaned up {} published outbox events older than {} days", deleted, properties.getRetentionDays());
        }
    }
}
