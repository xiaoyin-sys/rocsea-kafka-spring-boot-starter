// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

/**
 * Rocsea 单个消费者的“调参对象”（可由宿主应用声明为 Spring Bean）。
 *
 * <p>该对象只包含少量常见性能相关参数；当在 {@code @RocseaKafkaListener} 中指定了该 Bean 名称时，
 * Rocsea 会为该监听器创建一个新的 ConsumerFactory，并用这里的值覆盖对应参数。</p>
 * @author Yinpenghai
 */
public class RocseaKafkaConsumerTuning {
    /**
     * Kafka 服务器地址，默认取得是 rocsea.kafka.bootstrap-servers
     */
    private String bootstrapServers;

    /**
     * 每次 poll 的最大记录数
     */
    private Integer maxPollRecords = 20;

    /**
     * 最小 fetch 字节数
     */
    private Integer fetchMinBytes = 1024;

    /**
     * 最大 fetch 等待时间（毫秒）
     */
    private Integer fetchMaxWaitMs = 500;

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public Integer getMaxPollRecords() {
        return maxPollRecords;
    }

    public void setMaxPollRecords(Integer maxPollRecords) {
        this.maxPollRecords = maxPollRecords;
    }

    public Integer getFetchMinBytes() {
        return fetchMinBytes;
    }

    public void setFetchMinBytes(Integer fetchMinBytes) {
        this.fetchMinBytes = fetchMinBytes;
    }

    public Integer getFetchMaxWaitMs() {
        return fetchMaxWaitMs;
    }

    public void setFetchMaxWaitMs(Integer fetchMaxWaitMs) {
        this.fetchMaxWaitMs = fetchMaxWaitMs;
    }
}
