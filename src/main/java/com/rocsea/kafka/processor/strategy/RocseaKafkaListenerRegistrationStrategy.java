// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.springframework.context.ApplicationContext;

/**
 * Kafka 监听器注册策略。
 *
 * <p>不同业务入口对 Kafka 地址的选择规则不同：自定义 tuning、默认水印远程解析、
 * 非默认水印全局地址。将这些分支拆成策略后，后续新增协议或端点选择规则时只需要新增策略。</p>
 *
 * <p>宿主扩展策略可以实现 Spring {@code Ordered} 或声明 {@code @Order}；由于全局 bootstrap
 * 策略是始终匹配的兜底规则，扩展策略的顺序必须早于
 * {@link RocseaKafkaListenerRegistrationStrategyOrder#GLOBAL_BOOTSTRAP}。</p>
 */
public interface RocseaKafkaListenerRegistrationStrategy {

    boolean supports(RocseaKafkaListenerRegistration registration);

    void register(ApplicationContext applicationContext,
                  RocseaKafkaListenerRegistration registration,
                  RocseaKafkaListenerRegistrar registrar);
}
