package org.apache.flink.cep.cdc.source;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

/**
 * KafkaSource 工厂类，用于快速创建常见配置的 KafkaSource。
 */
public final class KafkaSourceFactory {

    private KafkaSourceFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 创建一个 String 类型的 KafkaSource，从 latest offset 开始消费。
     *
     * @param bootstrapServers Kafka 集群地址
     * @param topic            消费的 topic
     * @param groupId          消费者组 ID
     * @return KafkaSource&lt;String&gt; 实例
     */
    public static KafkaSource<String> createStringSource(String bootstrapServers, String topic, String groupId) {
        return createStringSource(bootstrapServers, topic, groupId, OffsetsInitializer.latest());
    }

    /**
     * 创建一个 String 类型的 KafkaSource。
     *
     * @param bootstrapServers  Kafka 集群地址
     * @param topic             消费的 topic
     * @param groupId           消费者组 ID
     * @param startingOffsets   起始消费位点
     * @return KafkaSource&lt;String&gt; 实例
     */
    public static KafkaSource<String> createStringSource(String bootstrapServers, String topic, String groupId,
                                                          OffsetsInitializer startingOffsets) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(startingOffsets)
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }
}
