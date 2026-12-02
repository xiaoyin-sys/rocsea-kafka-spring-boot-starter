// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.config.KafkaTopicProtocol;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.util.StringUtils;


/**
 * 默认平台水印远程端点解析策略。
 *
 * <p>{@code datasync_plus-} 是 Rocsea 平台默认 Topic 语义。进入该策略时，starter 必须先向
 * 端点解析服务 批量解析全部 Topic，确认每个 Topic 都有明确端点后再创建容器，避免部分监听启动。</p>
 */
public class RemoteEndpointKafkaListenerRegistrationStrategy
        implements RocseaKafkaListenerRegistrationStrategy, Ordered {

    private final EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport;

    public RemoteEndpointKafkaListenerRegistrationStrategy(
            EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport) {
        this.endpointRegistrationSupport = endpointRegistrationSupport;
    }

    @Override
    public int getOrder() {
        return RocseaKafkaListenerRegistrationStrategyOrder.REMOTE_ENDPOINT;
    }

    @Override
    public boolean supports(RocseaKafkaListenerRegistration registration) {
        return !StringUtils.hasText(registration.getConsumerTuningBeanName())
                && KafkaTopicProtocol.DEFAULT_TOPIC_PREFIX.equals(registration.getWatermarkName());
    }

    @Override
    public void register(ApplicationContext applicationContext,
                         RocseaKafkaListenerRegistration registration,
                         RocseaKafkaListenerRegistrar registrar) {
        endpointRegistrationSupport.register(registration, registrar,
                address -> registrar.getConsumerFactoryProvider().getConsumerFactory(address));
    }
}
