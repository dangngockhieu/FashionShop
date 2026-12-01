package com.fashion.common.messaging.outbox;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "fashionshop.outbox")
public class OutboxProperties {

    private boolean enabled = false;

    private long lockKey = 1001L;

    private int batchSize = 100;

    private long fixedDelayMs = 500L;

    private int retentionDays = 7;

    private long kafkaSendTimeoutSeconds = 5L;
}
