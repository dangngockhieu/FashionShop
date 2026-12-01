package com.fashion.common.messaging.config;

import com.fashion.common.messaging.idempotency.IdempotentMessageHelper;
import com.fashion.common.messaging.idempotency.ProcessedMessage;
import com.fashion.common.messaging.idempotency.ProcessedMessageRepository;
import com.fashion.common.messaging.outbox.OutboxEvent;
import com.fashion.common.messaging.outbox.OutboxPoller;
import com.fashion.common.messaging.outbox.OutboxProperties;
import com.fashion.common.messaging.outbox.OutboxPublisher;
import com.fashion.common.messaging.outbox.OutboxRepository;
import jakarta.persistence.EntityManager;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Bean;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import tools.jackson.databind.ObjectMapper;

@AutoConfiguration
@EnableConfigurationProperties(OutboxProperties.class)
@ConditionalOnClass({EntityManager.class, JpaRepository.class})
@ConditionalOnProperty(prefix = "fashionshop.outbox", name = "enabled", havingValue = "true")
@EntityScan(basePackageClasses = {OutboxEvent.class, ProcessedMessage.class})
@EnableJpaRepositories(basePackageClasses = {OutboxRepository.class, ProcessedMessageRepository.class})
@EnableScheduling
public class CommonMessagingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public OutboxPublisher outboxPublisher(OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        return new OutboxPublisher(outboxRepository, objectMapper);
    }

    @Bean
    @ConditionalOnMissingBean
    public IdempotentMessageHelper idempotentMessageHelper(ProcessedMessageRepository processedMessageRepository) {
        return new IdempotentMessageHelper(processedMessageRepository);
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass(KafkaTemplate.class)
    @ConditionalOnBean(KafkaTemplate.class)
    public OutboxPoller outboxPoller(
            OutboxRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            EntityManager entityManager,
            OutboxProperties properties) {
        return new OutboxPoller(outboxRepository, kafkaTemplate, entityManager, properties);
    }
}
