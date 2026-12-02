package com.rocsea.kafka.config;

/** Topic 前缀和建 Topic 占位消息，与现有生产端约定一致。 */
public final class KafkaTopicProtocol {
    public static final String DEFAULT_TOPIC_PREFIX = "datasync_plus-";
    public static final String CREATE_TOPIC_MESSAGE = "This Message For Create Topic By YinPengHai";

    private KafkaTopicProtocol() {
    }
}
