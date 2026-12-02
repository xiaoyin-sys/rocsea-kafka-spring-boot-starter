// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.apache.kafka.clients.consumer.internals.AbstractPartitionAssignor;
import org.apache.kafka.common.TopicPartition;

import java.util.*;

/**
 * 自定义 Hash 分配：按 TopicPartition 维度分配，尽量负载均衡
 * 注意：只会把分区分配给“订阅了该 topic”的 consumer
 * @author Yinpenghai
 */
public class CustomHashModAssignor extends AbstractPartitionAssignor {

    private static final int INITIAL_CAPACITY = 64;

    @Override
    public String name() {
        return "custom-hash-mod";
    }

    /**
     * 分配逻辑
     *
     * @param partitionsPerTopic   本次 rebalance 时，每个 topic 有多少个分区。例如：{"t1":3, "t2":1}
     * @param subscriptions        每个 consumer 订阅了哪些 topic
     * @return 分配结果 key=consumerId，value=该 consumer 拿到的分区列表
     */
    @Override
    public Map<String, List<TopicPartition>> assign(Map<String, Integer> partitionsPerTopic,
                                                    Map<String, Subscription> subscriptions) {

        Map<String, List<TopicPartition>> assignment = new HashMap<>(INITIAL_CAPACITY);
        if (subscriptions == null || subscriptions.isEmpty()) {
            return assignment;
        }

        // consumer 列表排序，保证分配尽可能稳定
        List<String> allConsumers = new ArrayList<>(subscriptions.keySet());
        allConsumers.sort(String::compareTo);

        // 预置所有 consumer key，避免返回缺 key
        for (String c : allConsumers) {
            assignment.put(c, new ArrayList<>());
        }

        // topic -> 订阅该 topic 的消费者列表（已排序）
        Map<String, List<String>> topicToConsumers = buildTopicToConsumers(allConsumers, subscriptions);

        for (Map.Entry<String, Integer> entry : partitionsPerTopic.entrySet()) {
            String topic = entry.getKey();
            int numPartitions = entry.getValue() == null ? 0 : entry.getValue();
            if (numPartitions <= 0) {
                continue;
            }

            List<String> candidates = topicToConsumers.get(topic);
            if (candidates == null || candidates.isEmpty()) {
                // 没有人订阅该 topic，跳过（Kafka 也无法分配）
                continue;
            }

            int candidateSize = candidates.size();
            for (int p = 0; p < numPartitions; p++) {
                TopicPartition tp = new TopicPartition(topic, p);

                // 用 (topic, partition) 做 hash，实现分区级均衡
                int idx = Math.floorMod(Objects.hash(topic, p), candidateSize);
                String selected = candidates.get(idx);

                assignment.get(selected).add(tp);
            }
        }

        return assignment;
    }

    private Map<String, List<String>> buildTopicToConsumers(List<String> allConsumers,
                                                           Map<String, Subscription> subscriptions) {

        Map<String, List<String>> map = new HashMap<>(INITIAL_CAPACITY);

        for (String consumerId : allConsumers) {
            Subscription sub = subscriptions.get(consumerId);
            if (sub == null || sub.topics() == null) {
                continue;
            }
            for (String topic : sub.topics()) {
                map.computeIfAbsent(topic, k -> new ArrayList<>()).add(consumerId);
            }
        }

        // 保证候选列表稳定（按 consumerId 排序）
        for (Map.Entry<String, List<String>> e : map.entrySet()) {
            e.getValue().sort(String::compareTo);
        }
        return map;
    }
}
