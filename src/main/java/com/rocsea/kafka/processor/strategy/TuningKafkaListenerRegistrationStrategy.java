// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.config.KafkaTopicProtocol;
import com.rocsea.kafka.config.RocseaKafkaConsumerTuning;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.util.StringUtils;

/**
 * 自定义消费调优策略。
 *
 * <p>调优参数优先于全局消费参数，但调优地址为空不代表可以忽略 Topic 所属集群：默认水印必须
 * 解析端点并在每个端点上保留同一套调优参数；空或自定义水印才使用全局地址。</p>
 */
public class TuningKafkaListenerRegistrationStrategy
        implements RocseaKafkaListenerRegistrationStrategy, Ordered {

    private final EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport;

    public TuningKafkaListenerRegistrationStrategy(
            EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport) {
        this.endpointRegistrationSupport = endpointRegistrationSupport;
    }

    @Override
    public int getOrder() {
        return RocseaKafkaListenerRegistrationStrategyOrder.TUNING;
    }

    @Override
    public boolean supports(RocseaKafkaListenerRegistration registration) {
        return StringUtils.hasText(registration.getConsumerTuningBeanName());
    }

    @Override
    public void register(ApplicationContext applicationContext,
                         RocseaKafkaListenerRegistration registration,
                         RocseaKafkaListenerRegistrar registrar) {
        RocseaKafkaConsumerTuning tuning = registrar.resolveConsumerTuning(applicationContext,
                registration.getConsumerTuningBeanName());
        if (StringUtils.hasText(tuning.getBootstrapServers())) {
            registrar.registerListener(registration, registration.getTopics(),
                    registrar.getConsumerFactoryProvider().createConsumerFactory(tuning, tuning.getBootstrapServers()));
            return;
        }
        if (KafkaTopicProtocol.DEFAULT_TOPIC_PREFIX.equals(registration.getWatermarkName())) {
            endpointRegistrationSupport.register(registration, registrar,
                    address -> registrar.getConsumerFactoryProvider().createConsumerFactory(tuning, address));
            return;
        }
        registrar.registerListener(registration, registration.getTopics(),
                registrar.getConsumerFactoryProvider().createConsumerFactory(tuning,
                        registrar.getConsumerFactoryProvider().getGlobalBootstrapServers()));
    }
}
