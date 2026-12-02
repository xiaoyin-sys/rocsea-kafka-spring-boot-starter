// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.util;

import com.rocsea.kafka.config.KafkaTopicProtocol;
import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.exception.KafkaRegisterListenerException;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.listener.RocseaBatchOrderlyListener;
import com.rocsea.kafka.listener.KafkaBatchMessageListener;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.Map;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 动态 Kafka 监听器注册器
 *
 * @author Yinpenghai
 */
public class DynamicKafkaListenerRegistry {
    private static final Logger logger = LoggerFactory.getLogger(DynamicKafkaListenerRegistry.class);

    private static final int SINGLE_THREAD = 1;

    private final RocseaConsumerFactoryProvider consumerFactoryProvider;
    private final RocseaKafkaOffsetSkipHandler offsetSkipHandler;
    private final RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar;
    private final KafkaEndpointResolver endpointResolver;
    private final RocseaKafkaEndpointResolverProperties endpointResolverProperties;


    private final Map<String, Lock> registeringTopics = new ConcurrentHashMap<>();

    /**
     * 构造函数注入 ConsumerFactory 和 OffsetSkipHandler
     *
     * @param consumerFactoryProvider Rocsea 消费者工厂提供器
     * @param offsetSkipHandler       offset跳过处理器
     */
    public DynamicKafkaListenerRegistry(RocseaConsumerFactoryProvider consumerFactoryProvider,
                                        RocseaKafkaOffsetSkipHandler offsetSkipHandler,
                                        RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar) {
        this(consumerFactoryProvider, offsetSkipHandler, metadataRegistryRegistrar, null);
    }

    public DynamicKafkaListenerRegistry(RocseaConsumerFactoryProvider consumerFactoryProvider,
                                        RocseaKafkaOffsetSkipHandler offsetSkipHandler,
                                        RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar,
                                        KafkaEndpointResolver endpointResolver) {
        this(consumerFactoryProvider, offsetSkipHandler, metadataRegistryRegistrar, endpointResolver,
                new RocseaKafkaEndpointResolverProperties());
    }

    public DynamicKafkaListenerRegistry(RocseaConsumerFactoryProvider consumerFactoryProvider,
                                        RocseaKafkaOffsetSkipHandler offsetSkipHandler,
                                        RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar,
                                        KafkaEndpointResolver endpointResolver,
                                        RocseaKafkaEndpointResolverProperties endpointResolverProperties) {
        this.consumerFactoryProvider = consumerFactoryProvider;
        this.offsetSkipHandler = offsetSkipHandler;
        this.metadataRegistryRegistrar = metadataRegistryRegistrar;
        this.endpointResolver = endpointResolver;
        this.endpointResolverProperties = endpointResolverProperties;
    }

    private final Map<String, ConcurrentMessageListenerContainer<Object, Object>> listenerContainers = new ConcurrentHashMap<>();

    /**
     * 注册新的 Kafka 监听器
     *
     * @param topic    需要监听的 topic
     * @param groupId  消费组 ID
     * @param listener 自定义的 Kafka 批量消息处理逻辑
     */
    public void registerKafkaListener(String topic, String groupId, RocseaBatchOrderlyListener listener) {
        if (topic == null || topic.isEmpty()) {
            throw new KafkaRegisterListenerException("Topic cannot be empty.");
        }

        if (groupId == null || groupId.isEmpty()) {
            throw new KafkaRegisterListenerException("GroupId cannot be empty.");
        }

        final String key = getListenerKey(topic, groupId);
        Lock lock = registeringTopics.computeIfAbsent(key, k -> new ReentrantLock());

        // 使用锁防止重复注册
        lock.lock();
        try {
            if (listenerContainers.containsKey(key)) {
                throw new KafkaRegisterListenerException("Kafka listener for topic " + topic + " and groupId " + groupId + " already exists.");
            }

            final String realTopic = KafkaTopicProtocol.DEFAULT_TOPIC_PREFIX + topic;
            ContainerProperties containerProps = new ContainerProperties(realTopic);

            containerProps.setGroupId(groupId);
            containerProps.setAckMode(ContainerProperties.AckMode.MANUAL);

            if (endpointResolver == null) {
                throw new KafkaRegisterListenerException("动态监听注册缺少 KafkaEndpointResolver，topic=" + realTopic);
            }
            final TopicEndpoint endpoint;
            try {
                java.util.List<TopicEndpoint> endpoints = endpointResolver.resolve(Collections.singletonList(realTopic));
                if (endpoints.size() != 1) {
                    throw new IllegalStateException("解析结果数量不是 1");
                }
                endpoint = endpoints.get(0);
                if (endpoint == null || !realTopic.equals(endpoint.getTopic())
                        || !org.springframework.util.StringUtils.hasText(endpoint.getEndpointAddress())) {
                    throw new IllegalStateException("解析结果缺少当前 Topic 或 endpointAddress");
                }
            } catch (RuntimeException e) {
                if (endpointResolverProperties.isFailFast()) {
                    throw new KafkaRegisterListenerException("动态监听 Topic 端点解析失败，topic=" + realTopic
                            + "，原因=" + e.getMessage());
                }
                // 解析失败时不写入容器表，finally 会释放注册锁，端点恢复后允许相同业务键再次注册。
                logger.warn("动态监听 Topic 端点解析失败，已跳过监听器注册，topic={}，groupId={}，failFast=false",
                        realTopic, groupId, e);
                return;
            }
            ConsumerFactory<Object, Object> consumerFactory =
                    consumerFactoryProvider.getConsumerFactory(endpoint.getEndpointAddress());
            ConcurrentMessageListenerContainer<Object, Object> container =
                    createContainer(consumerFactory, containerProps);

            // 动态注册现在也支持offset跳过功能
            String instanceKey = consumerFactoryProvider.resolveInstanceKey(consumerFactory);
            container.setupMessageListener(new KafkaBatchMessageListener(listener, offsetSkipHandler, groupId, instanceKey));

            container.setConcurrency(SINGLE_THREAD);
            startContainer(container);
            // container.start() 之后异步注册元数据：不影响主流程，异常只记录日志
            try {
                if (metadataRegistryRegistrar != null) {
                    metadataRegistryRegistrar.registerAsync(instanceKey, groupId, new String[]{realTopic}, consumerFactory);
                }
            } catch (Exception e) {
                logger.error("failed to submit metadata registry async task. instanceKey={}, groupId={}", instanceKey, groupId, e);
            }

            listenerContainers.put(key, container);
            logger.info("动态 Kafka 监听容器已启动，topic={}，groupId={}，instanceKey={}",
                    realTopic, groupId, instanceKey);

        } finally {
            // 注册完成后，移除锁
            registeringTopics.remove(key);
            lock.unlock();
        }
    }

    /**
     * 根据 topic 和 groupId 生成唯一键
     */
    private String getListenerKey(String topic, String groupId) {
        return topic + "-" + groupId;
    }

    /**
     * 取消 Kafka 监听器
     *
     * @param topic   需要取消监听的 topic
     * @param groupId 消费组 ID
     */
    public void removeKafkaListener(String topic, String groupId) {
        if (topic == null || topic.isEmpty()) {
            throw new KafkaRegisterListenerException("Topic cannot be empty.");
        }
        final String key = getListenerKey(topic, groupId);

        ConcurrentMessageListenerContainer<Object, Object> container = listenerContainers.remove(key);
        if (container != null) {
            stopContainer(container);
        } else {
            throw new KafkaRegisterListenerException("Kafka listener for topic " + topic + " not found.");
        }
    }

    /** 测试扩展点：生产环境创建标准 Spring Kafka 监听容器。 */
    protected ConcurrentMessageListenerContainer<Object, Object> createContainer(
            ConsumerFactory<Object, Object> consumerFactory, ContainerProperties containerProperties) {
        return new ConcurrentMessageListenerContainer<>(consumerFactory, containerProperties);
    }

    /** 测试扩展点：启动容器。 */
    protected void startContainer(ConcurrentMessageListenerContainer<Object, Object> container) {
        container.start();
    }

    /** 测试扩展点：停止容器。 */
    protected void stopContainer(ConcurrentMessageListenerContainer<Object, Object> container) {
        container.stop();
    }
}
