// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotationAwareOrderComparator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * 有序的 Kafka 监听注册策略链。
 *
 * <p>策略集合可能同时来自 starter 默认配置和宿主应用扩展。这里集中排序并保存不可变快照，
 * 避免 Spring Bean 发现顺序或调用方后续修改原集合造成监听器路由结果不稳定。</p>
 */
public final class RocseaKafkaListenerRegistrationStrategyChain {

    private final Supplier<List<RocseaKafkaListenerRegistrationStrategy>> strategySupplier;
    private volatile List<RocseaKafkaListenerRegistrationStrategy> strategies;

    public RocseaKafkaListenerRegistrationStrategyChain(
            Supplier<List<RocseaKafkaListenerRegistrationStrategy>> strategySupplier) {
        this.strategySupplier = Objects.requireNonNull(strategySupplier, "监听注册策略提供器不能为空");
    }

    private List<RocseaKafkaListenerRegistrationStrategy> getStrategies() {
        List<RocseaKafkaListenerRegistrationStrategy> current = strategies;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (strategies == null) {
                strategies = loadStrategies();
            }
            return strategies;
        }
    }

    private List<RocseaKafkaListenerRegistrationStrategy> loadStrategies() {
        List<RocseaKafkaListenerRegistrationStrategy> suppliedStrategies =
                Objects.requireNonNull(strategySupplier.get(), "监听注册策略集合不能为空");
        List<RocseaKafkaListenerRegistrationStrategy> orderedStrategies = new ArrayList<>(suppliedStrategies);
        if (orderedStrategies.contains(null)) {
            throw new IllegalArgumentException("监听注册策略集合不能包含空元素");
        }
        AnnotationAwareOrderComparator.sort(orderedStrategies);
        return Collections.unmodifiableList(orderedStrategies);
    }

    public void register(ApplicationContext applicationContext,
                         RocseaKafkaListenerRegistration registration,
                         RocseaKafkaListenerRegistrar registrar) {
        for (RocseaKafkaListenerRegistrationStrategy strategy : getStrategies()) {
            if (strategy.supports(registration)) {
                strategy.register(applicationContext, registration, registrar);
                return;
            }
        }
        throw new IllegalStateException("未找到可用的 Kafka 监听器注册策略，bean=" + registration.getBeanName());
    }
}
