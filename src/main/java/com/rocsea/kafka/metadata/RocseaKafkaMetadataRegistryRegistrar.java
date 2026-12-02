// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import com.rocsea.kafka.model.RegistryRequest;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.*;

/**
 * 注册 Kafka listener 元数据到外部服务（异步、失败只记日志）。
 * @author Yinpenghai
 */
public class RocseaKafkaMetadataRegistryRegistrar implements EnvironmentAware {

    private static final Logger logger = LoggerFactory.getLogger(RocseaKafkaMetadataRegistryRegistrar.class);

    private final MetadataRegistryClient metadataRegistryClient;
    private final Executor executor;
    private Environment environment;

    public RocseaKafkaMetadataRegistryRegistrar(MetadataRegistryClient metadataRegistryClient,
                                                 Executor executor) {
        this.metadataRegistryClient = metadataRegistryClient;
        this.executor = executor;
    }

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    /**
     * 在 listener container 启动后调用。异步执行，不阻塞主流程。
     */
    public void registerAsync(String instanceKey,
                              String groupId,
                              String[] topics,
                              ConsumerFactory<Object, Object> consumerFactory) {
        if (topics == null || topics.length == 0) {
            return;
        }

        try {
            CompletableFuture.runAsync(() -> {
                for (String topic : topics) {
                    try {
                        int partitions = resolvePartitionCount(topic, consumerFactory);
                        RegistryRequest request = new RegistryRequest();
                        request.setInstanceKey(instanceKey);
                        request.setGroupId(groupId);
                        request.setTopic(topic);
                        request.setPartitions(partitions);
                        request.setAppName(environment.getProperty("spring.application.name"));
                        metadataRegistryClient.register(request);
                    } catch (Exception e) {
                    // 该功能非必要：只记录错误日志，不向外抛出
                    logger.error("failed to register kafka metadata. instanceKey={}, groupId={}, topic={}",
                            instanceKey, groupId, topic, e);
                    }
                }
            }, executor).exceptionally(ex -> {
                logger.error("metadata registry async task failed", ex);
                return null;
            });
        } catch (RejectedExecutionException e) {
            // 队列满时放弃本次旁路登记，避免调用方线程执行网络 I/O 而拖慢监听器启动。
            logger.warn("metadata registry task rejected, skip registration. instanceKey={}, groupId={}",
                    instanceKey, groupId, e);
        }
    }

    /**
     * 尽量获取 topic 的分区数；失败则返回 0。
     */
    private int resolvePartitionCount(String topic, ConsumerFactory<Object, Object> consumerFactory) {
        try {
            Map<String, Object> props = extractKafkaClientProps(consumerFactory);
            if (props == null || props.isEmpty()) {
                return 0;
            }
            Object bs = props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
            if (bs == null) {
                return 0;
            }

            try (AdminClient admin = AdminClient.create(props)) {
                DescribeTopicsResult result = admin.describeTopics(Collections.singleton(topic));
                TopicDescription desc = result.values().get(topic).get(2, TimeUnit.SECONDS);
                return desc.partitions() == null ? 0 : desc.partitions().size();
            }
        } catch (Exception e) {
            logger.debug("cannot resolve partition count for topic={}, fallback to 0", topic, e);
            return 0;
        }
    }

    private Map<String, Object> extractKafkaClientProps(ConsumerFactory<Object, Object> consumerFactory) {
        if (consumerFactory instanceof DefaultKafkaConsumerFactory) {
            return ((DefaultKafkaConsumerFactory<Object, Object>) consumerFactory).getConfigurationProperties();
        }
        return null;
    }

}
