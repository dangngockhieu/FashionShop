package com.fashion.common.messaging.topics;

public final class KafkaTopics {

    private KafkaTopics() {
    }

    public static final String INVENTORY_COMMANDS = "inventory.commands";
    public static final String INVENTORY_REPLIES = "inventory.replies";

    public static final String PROMOTION_COMMANDS = "promotion.commands";
    public static final String PROMOTION_REPLIES = "promotion.replies";

    public static final String LOYALTY_COMMANDS = "loyalty.commands";
    public static final String LOYALTY_REPLIES = "loyalty.replies";

    public static final String PAYMENT_COMMANDS = "payment.commands";
    public static final String PAYMENT_REPLIES = "payment.replies";

    public static final String ORDER_EVENTS = "order.events";
    public static final String LOYALTY_EVENTS = "loyalty.events";
    public static final String CATALOG_EVENTS = "catalog.events";
}
