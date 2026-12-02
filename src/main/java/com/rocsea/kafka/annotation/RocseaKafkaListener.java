// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.annotation;

import com.rocsea.kafka.config.KafkaTopicProtocol;

import java.lang.annotation.*;

/**
 * Rocsea订阅监听器
 * @author Yinpenghai
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface RocseaKafkaListener {
    /**
     * 订阅的主题
     * @return 订阅的主题
     */
    String[] topics() default {};

    /**
     * 消费组
     * @return 消费组
     */
    String groupId() default "";

    /**
     * 消费者线程数（listener container concurrency）。
     *
     * <p>默认 1；会直接应用到 {@code ConcurrentMessageListenerContainer#setConcurrency(int)}。</p>
     */
    int consumerThreads() default 1;

    /**
     * 指定 {@link com.rocsea.kafka.config.RocseaKafkaConsumerTuning} 的 Spring Bean 名称。
     *
     * <p>当设置该值时，Rocsea 将为当前监听器创建一个新的 ConsumerFactory，
     * 并用该 tuning bean 中的参数覆盖（maxPollRecords/fetchMinBytes/fetchMaxWaitMs）。</p>
     */
    String consumerTuningBeanName() default "";

    /**
     * Topic 水印（前缀）名称，默认 {@code datasync_plus-}。
     *
     * <p>最终订阅 topic = watermarkName + 解析后的 topics 值（支持 ${} 占位符）。</p>
     */
    String watermarkName() default KafkaTopicProtocol.DEFAULT_TOPIC_PREFIX;
}
