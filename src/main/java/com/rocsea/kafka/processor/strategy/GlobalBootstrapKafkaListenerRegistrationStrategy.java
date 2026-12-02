// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;

/**
 * 全局 bootstrap 地址策略。
 *
 * <p>空水印或自定义水印代表非平台默认 Topic，继续沿用宿主应用显式提供的全局 Kafka 地址，
 * 不访问端点解析服务，保证升级前后的兼容行为。</p>
 */
public class GlobalBootstrapKafkaListenerRegistrationStrategy
        implements RocseaKafkaListenerRegistrationStrategy, Ordered {

    @Override
    public int getOrder() {
        return RocseaKafkaListenerRegistrationStrategyOrder.GLOBAL_BOOTSTRAP;
    }

    @Override
    public boolean supports(RocseaKafkaListenerRegistration registration) {
        return true;
    }

    @Override
    public void register(ApplicationContext applicationContext,
                         RocseaKafkaListenerRegistration registration,
                         RocseaKafkaListenerRegistrar registrar) {
        registrar.registerListener(registration, registration.getTopics(),
                registrar.getConsumerFactoryProvider().getConsumerFactory());
    }
}
