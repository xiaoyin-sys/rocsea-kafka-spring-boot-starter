# Rocsea Kafka Spring Boot Starter

为 Spring Boot 应用提供 Kafka 批量消费、动态监听、按 Topic 路由到不同 Kafka 集群，以及按分区过滤低位点消息。

## 构建与安装

基于 Java 8、Spring Boot `2.3.12.RELEASE`、Spring Framework `5.2.15.RELEASE`、Spring Kafka `2.5.14.RELEASE`、Kafka Clients `2.5.1` 和 Jackson `2.11.4` 构建。依赖版本由 Spring Boot BOM 管理，构建依赖从 Maven Central 解析。

已发布到 [Maven Central](https://repo.maven.apache.org/maven2/io/github/xiaoyin-sys/rocsea-kafka-spring-boot-starter/1.0.0/)。

在使用 Spring Boot `2.3.12.RELEASE` 父 POM 或 BOM 的宿主应用中添加以下依赖。宿主需要提供 Spring Boot 运行环境和 `spring-kafka`。Kafka 依赖的版本由宿主的 BOM 管理。

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
<dependency>
    <groupId>io.github.xiaoyin-sys</groupId>
    <artifactId>rocsea-kafka-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

如需从源码构建，在项目根目录运行以下命令，将构件安装到本地 Maven 仓库。

```shell
mvn clean install
```

## 快速开始

启动可访问的 Kafka broker，准备名为 `orders.created` 的 Topic，并在宿主应用的 `application.properties` 中配置 broker 地址。

```properties
rocsea.kafka.bootstrap-servers=localhost:9092
```

把以下组件放到宿主应用的组件扫描范围内。显式设置 `watermarkName = ""` 会按原名订阅 `orders.created`，并使用上面的全局地址。

```java
import com.rocsea.kafka.annotation.RocseaKafkaListener;
import com.rocsea.kafka.listener.RocseaBatchOrderlyListener;
import com.rocsea.kafka.model.KafkaMessage;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@RocseaKafkaListener(
        topics = "orders.created",
        groupId = "orders-consumer",
        watermarkName = ""
)
public class OrderConsumer implements RocseaBatchOrderlyListener {
    @Override
    public void onMessage(List<KafkaMessage> messages) {
        for (KafkaMessage message : messages) {
            System.out.println(message.getContent() + " [offset=" + message.getOffset() + "]");
        }
    }
}
```

监听器接收一批 `KafkaMessage`，包含 Topic、分区、offset、时间戳、key 和消息内容。批处理回调成功返回后，starter 会手动确认该批消息。新消费组默认从最新位点开始，可使用 `rocsea.kafka.auto-offset-reset=earliest` 读取已经存在的消息。

## 消费参数

| 配置项 | 默认值 |
| --- | --- |
| `rocsea.kafka.bootstrap-servers` | 无 |
| `rocsea.kafka.max-poll-records` | `20` |
| `rocsea.kafka.auto-offset-reset` | `latest` |
| `rocsea.kafka.heartbeat-interval-ms` | `9000` |
| `rocsea.kafka.session-timeout-ms` | `30000` |
| `rocsea.kafka.max-poll-interval-ms` | `300000` |
| `rocsea.kafka.fetch-min-bytes` | `1024` |
| `rocsea.kafka.fetch-max-wait-ms` | `500` |

前六项仍接受点分隔写法，例如 `rocsea.kafka.bootstrap.servers`。两种写法同时设置时，非空的短横线写法优先。

如需给单个监听器设置独立的地址或拉取参数，在宿主的 `@Configuration` 类中声明 `com.rocsea.kafka.config.RocseaKafkaConsumerTuning` 类型的 Bean，并在监听器注解上指定 `consumerTuningBeanName = "ordersTuning"`。

```java
@Bean
public RocseaKafkaConsumerTuning ordersTuning() {
    RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
    tuning.setBootstrapServers("broker-b:9092");
    tuning.setMaxPollRecords(100);
    tuning.setFetchMinBytes(4096);
    tuning.setFetchMaxWaitMs(800);
    return tuning;
}
```

## Topic 端点解析

注解监听器把 `watermarkName` 拼在每个 Topic 前面。Kafka 地址按以下顺序选择。

1. 调优 Bean 设置了 `bootstrapServers` 时，使用该地址。
2. 调优 Bean 未提供地址且前缀为默认值 `datasync_plus-` 时，通过 `KafkaEndpointResolver` 解析完整 Topic。解析到多个地址时按地址创建容器，每个容器应用各自的 `consumerThreads`，默认并发度为 1。
3. 调优 Bean 未提供地址且前缀为空或为自定义值时，使用全局 `rocsea.kafka.bootstrap-servers`。

宿主可以提供 `com.rocsea.kafka.endpoint.KafkaEndpointResolver` Bean，或配置内置 HTTP 解析器的服务地址。

```properties
rocsea.kafka.endpoint-resolver.base-url=https://resolver.example
rocsea.kafka.endpoint-resolver.connect-timeout-ms=1500
rocsea.kafka.endpoint-resolver.read-timeout-ms=2500
rocsea.kafka.endpoint-resolver.max-attempts=2
rocsea.kafka.endpoint-resolver.fail-fast=true
```

内置解析器向服务地址下的 `/internal/sync/tables/kafka-endpoints/resolve` 发送 JSON POST。每个请求 Topic 都需要一条对应的 `endpointAddress`。

```json
{"topics":["datasync_plus-orders.created"]}
```

```json
{"success":true,"data":[{"topic":"datasync_plus-orders.created","endpointAddress":"broker-b:9092"}]}
```

默认 `fail-fast=true` 时，端点解析或结果校验失败会抛出注册异常。设为 `false` 会记录警告并跳过该监听器的全部 Topic。解析失败时始终禁止回退到全局地址。Topic 与集群的映射变更在下一次注册时生效。

## 动态监听

注入 `com.rocsea.kafka.util.DynamicKafkaListenerRegistry`，在运行时注册或移除监听器。动态注册固定添加 `datasync_plus-`，并使用上面的 HTTP 解析器或自定义 `KafkaEndpointResolver` Bean。

```java
registry.registerKafkaListener("orders.created", "orders-dynamic", messages -> {
    messages.forEach(message -> System.out.println(message.getContent()));
});

// 需要停止消费时，使用注册时传入的 Topic 和消费组
registry.removeKafkaListener("orders.created", "orders-dynamic");
```

动态注册同样受 `rocsea.kafka.endpoint-resolver.fail-fast` 控制。设为 `false` 时，端点解析失败会记录警告，方法正常返回，服务恢复后可用相同的 Topic 和消费组重试。

## 监听元数据登记

默认关闭。启用后，监听器启动时异步登记 Kafka 实例、消费组、完整 Topic、分区数和应用名，登记失败只记录日志。

```properties
rocsea.kafka.metadata-registry.enabled=true
rocsea.kafka.metadata-registry.base-url=https://registry.example
```

内置客户端向服务地址下的 `/internal/kafka/offset/config` 发送 JSON POST。宿主也可在启用后提供 `com.rocsea.kafka.metadata.MetadataRegistryClient` Bean。

## 按位点过滤消息

在消费时按实例、消费组、完整 Topic 和分区应用规则。实例标识取自 bootstrap 地址中第一个 broker 的主机名。下例会过滤 `broker-a` 上 `orders.created` 分区 0 中 offset 小于 `1000` 的消息。

```properties
rocsea.kafka.offset-skip.config.broker-a.orders-consumer.orders.created.0=1000
```

兼容格式使用 `compat` 替代实例标识。实例规则和兼容规则同时存在时，优先使用实例规则。

```properties
rocsea.kafka.offset-skip.config.compat.orders-consumer.orders.created.0=1000
```

## 许可证

本项目采用 [Apache License 2.0](LICENSE)。Rocsea 1.0.0 基于既有的 Kafka starter 修改，更新了 Maven 坐标、Java 命名空间和远程服务配置，保留源码中的原始作者标注。
