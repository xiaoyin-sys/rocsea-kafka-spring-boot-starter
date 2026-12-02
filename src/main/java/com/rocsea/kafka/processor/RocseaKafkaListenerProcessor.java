// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor;

import com.rocsea.kafka.annotation.RocseaKafkaListener;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.listener.RocseaListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.EnvironmentAware;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.List;

/**
 * Rocsea Kafka 监听器处理器。
 *
 * <p>处理器只负责发现 {@link RocseaKafkaListener}、等待 Spring 容器刷新完成并解析占位符；
 * 具体使用 tuning、全局地址还是远程端点解析，由 {@link RocseaKafkaListenerRegistrar} 内部策略决定。</p>
 *
 * @author Yinpenghai
 */
public class RocseaKafkaListenerProcessor implements BeanPostProcessor, EnvironmentAware,
        ApplicationListener<ContextRefreshedEvent> {

    private static final Logger logger = LoggerFactory.getLogger(RocseaKafkaListenerProcessor.class);

    private final RocseaKafkaListenerRegistrar listenerRegistrar;
    private Environment environment;
    private final List<PendingListener> pendingListeners = new ArrayList<>();

    public RocseaKafkaListenerProcessor(RocseaKafkaListenerRegistrar listenerRegistrar) {
        this.listenerRegistrar = listenerRegistrar;
        logger.info("RocseaKafkaListenerProcessor created, will delay listener registration");
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        Class<?> targetClass = AopProxyUtils.ultimateTargetClass(bean);
        RocseaKafkaListener listenerAnnotation =
                AnnotatedElementUtils.findMergedAnnotation(targetClass, RocseaKafkaListener.class);
        if (listenerAnnotation != null && bean instanceof RocseaListener) {
            logger.info("Found @RocseaKafkaListener on bean: {}, deferring registration until context is fully initialized", beanName);
            pendingListeners.add(new PendingListener(bean, listenerAnnotation, beanName));
        }
        return bean;
    }

    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        if (pendingListeners.isEmpty()) {
            return;
        }

        ApplicationContext applicationContext = event.getApplicationContext();
        logger.info("Context refreshed, processing {} pending listeners", pendingListeners.size());

        injectOffsetSkipHandler(applicationContext);
        for (PendingListener pending : pendingListeners) {
            try {
                RocseaKafkaListenerRegistration registration = buildRegistration(pending);
                listenerRegistrar.register(applicationContext, registration);
                // 端点解析可配置为失败后跳过，因此这里只表示注册请求处理完成，不能断言容器一定已创建。
                logger.info("Finished processing listener registration for bean: {}", pending.beanName);
            } catch (Exception e) {
                logger.error("Failed to register listener for bean: {}", pending.beanName, e);
                throw e;
            }
        }
        pendingListeners.clear();
        logger.info("pending listeners have been processed and registered");
    }

    private void injectOffsetSkipHandler(ApplicationContext applicationContext) {
        try {
            listenerRegistrar.setOffsetSkipHandler(applicationContext.getBean(RocseaKafkaOffsetSkipHandler.class));
            logger.info("Successfully injected RocseaOffsetSkipHandler after context refresh");
        } catch (Exception e) {
            logger.error("Failed to inject RocseaOffsetSkipHandler", e);
            throw new RuntimeException("Cannot initialize RocseaKafkaListenerProcessor: offsetSkipHandler not available", e);
        }
    }

    private RocseaKafkaListenerRegistration buildRegistration(PendingListener pending) {
        String[] topics = pending.annotation.topics();
        String watermarkName = resolveWatermarkName(pending.annotation.watermarkName());
        String[] resolvedTopics = resolveTopics(topics, watermarkName);
        String groupId = resolveGroupId(pending.annotation.groupId());
        int consumerThreads = pending.annotation.consumerThreads();
        String consumerTuningBeanName = environment.resolvePlaceholders(pending.annotation.consumerTuningBeanName());
        return RocseaKafkaListenerRegistration.builder()
                .bean(pending.bean)
                .annotation(pending.annotation)
                .beanName(pending.beanName)
                .watermarkName(watermarkName)
                .topics(resolvedTopics)
                .groupId(groupId)
                .consumerThreads(consumerThreads)
                .consumerTuningBeanName(consumerTuningBeanName)
                .build();
    }

    private String[] resolveTopics(String[] topics, String watermarkName) {
        List<String> result = new ArrayList<>();
        for (String topic : topics) {
            result.add(resolveTopic(topic, watermarkName));
        }
        return result.toArray(new String[0]);
    }

    private String resolveTopic(String rawTopic, String watermarkName) {
        final String resolvedTopic = environment.resolvePlaceholders(rawTopic);
        return watermarkName + resolvedTopic;
    }

    private String resolveWatermarkName(String watermarkName) {
        return environment.resolvePlaceholders(watermarkName);
    }

    private String resolveGroupId(String groupId) {
        return environment.resolvePlaceholders(groupId);
    }

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    /** 待处理的监听器信息。 */
    private static class PendingListener {
        final Object bean;
        final RocseaKafkaListener annotation;
        final String beanName;

        PendingListener(Object bean, RocseaKafkaListener annotation, String beanName) {
            this.bean = bean;
            this.annotation = annotation;
            this.beanName = beanName;
        }
    }
}
