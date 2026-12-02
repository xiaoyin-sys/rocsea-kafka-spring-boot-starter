// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor;

import com.rocsea.kafka.annotation.RocseaKafkaListener;

/**
 * 监听器注册请求上下文。
 *
 * <p>注解扫描、占位符解析和注册策略选择拆开后，需要一个稳定对象承载业务监听器的
 * 原始注解、实际 Topic、消费组等信息，避免后续新增策略时继续扩展处理器构造方法。</p>
 */
public class RocseaKafkaListenerRegistration {

    private final Object bean;
    private final RocseaKafkaListener annotation;
    private final String beanName;
    private final String watermarkName;
    private final String[] topics;
    private final String groupId;
    private final int consumerThreads;
    private final String consumerTuningBeanName;

    private RocseaKafkaListenerRegistration(Builder builder) {
        this.bean = builder.bean;
        this.annotation = builder.annotation;
        this.beanName = builder.beanName;
        this.watermarkName = builder.watermarkName;
        this.topics = builder.topics;
        this.groupId = builder.groupId;
        this.consumerThreads = builder.consumerThreads;
        this.consumerTuningBeanName = builder.consumerTuningBeanName;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Object getBean() {
        return bean;
    }

    public RocseaKafkaListener getAnnotation() {
        return annotation;
    }

    public String getBeanName() {
        return beanName;
    }

    public String getWatermarkName() {
        return watermarkName;
    }

    public String[] getTopics() {
        return topics;
    }

    public String getGroupId() {
        return groupId;
    }

    public int getConsumerThreads() {
        return consumerThreads;
    }

    /** 已完成占位符解析的调优 Bean 名称，策略不得再读取原始注解。 */
    public String getConsumerTuningBeanName() {
        return consumerTuningBeanName;
    }

    /**
     * 注册上下文构建器。
     *
     * <p>监听注册的解析字段会随能力演进增加。使用具名构建步骤避免多个 String 参数位置混淆，
     * 同时让最终上下文在构建后保持不可变。</p>
     */
    public static final class Builder {
        private Object bean;
        private RocseaKafkaListener annotation;
        private String beanName;
        private String watermarkName;
        private String[] topics;
        private String groupId;
        private int consumerThreads;
        private String consumerTuningBeanName;

        public Builder bean(Object value) { this.bean = value; return this; }
        public Builder annotation(RocseaKafkaListener value) { this.annotation = value; return this; }
        public Builder beanName(String value) { this.beanName = value; return this; }
        public Builder watermarkName(String value) { this.watermarkName = value; return this; }
        public Builder topics(String[] value) { this.topics = value; return this; }
        public Builder groupId(String value) { this.groupId = value; return this; }
        public Builder consumerThreads(int value) { this.consumerThreads = value; return this; }
        public Builder consumerTuningBeanName(String value) { this.consumerTuningBeanName = value; return this; }

        public RocseaKafkaListenerRegistration build() {
            return new RocseaKafkaListenerRegistration(this);
        }
    }
}
