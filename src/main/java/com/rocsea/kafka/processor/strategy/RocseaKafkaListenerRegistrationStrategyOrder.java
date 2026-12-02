// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import org.springframework.core.Ordered;

/**
 * Rocsea Kafka 监听注册策略的默认顺序。
 *
 * <p>数值越小越先执行。全局 bootstrap 策略是始终匹配的业务兜底，必须保持在注册链末尾；
 * 宿主应用扩展策略时应选择小于 {@link #GLOBAL_BOOTSTRAP} 的顺序，避免被兜底策略提前截获。</p>
 */
public final class RocseaKafkaListenerRegistrationStrategyOrder {

    public static final int TUNING = 100;
    public static final int REMOTE_ENDPOINT = 200;
    public static final int GLOBAL_BOOTSTRAP = Ordered.LOWEST_PRECEDENCE;

    private RocseaKafkaListenerRegistrationStrategyOrder() {
    }
}
