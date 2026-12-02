// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.model;

/**
 * 元数据注册接口请求对象（JavaBean），便于未来扩展字段。
 * @author Yinpenghai
 */
public class RegistryRequest {

    private String instanceKey;
    private String groupId;
    private String topic;
    private int partitions;
    private String appName;

    public String getInstanceKey() {
        return instanceKey;
    }

    public void setInstanceKey(String instanceKey) {
        this.instanceKey = instanceKey;
    }

    public String getGroupId() {
        return groupId;
    }

    public void setGroupId(String groupId) {
        this.groupId = groupId;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public int getPartitions() {
        return partitions;
    }

    public void setPartitions(int partitions) {
        this.partitions = partitions;
    }

    public String getAppName() {
        return appName;
    }

    public void setAppName(String appName) {
        this.appName = appName;
    }
}
