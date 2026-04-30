package org.apache.flink.cep.cdc.sink;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;

/**
 * KafkaSink 工厂类，用于快速创建常见配置的 KafkaSink。
 */
public final class KafkaSinkFactory {

    private KafkaSinkFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 创建一个 String 类型的 KafkaSink，使用 AT_LEAST_ONCE 语义。
     *
     * @param bootstrapServers Kafka 集群地址
     * @param topic            目标 topic
     * @return KafkaSink&lt;String&gt; 实例
     */
    public static KafkaSink<String> createStringSink(String bootstrapServers, String topic) {
        return createStringSink(bootstrapServers, topic, DeliveryGuarantee.AT_LEAST_ONCE);
    }

    /**
     * 创建一个 String 类型的 KafkaSink。
     *
     * @param bootstrapServers  Kafka 集群地址
     * @param topic             目标 topic
     * @param deliveryGuarantee 投递语义保障级别
     * @return KafkaSink&lt;String&gt; 实例
     */
    public static KafkaSink<String> createStringSink(String bootstrapServers, String topic,
                                                      DeliveryGuarantee deliveryGuarantee) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(deliveryGuarantee)
                .build();
    }
}
