package com.sigmob.realtime.utils;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.*;
import com.sigmob.realtime.conf.KafkaConfigPlus;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;


/**
 * @author: guanchen.yang
 * @date: 2022-08-31 19:59
 **/
public class KafkaUtils {

    public static KafkaSink<JSONObject> getKafkaSink(ParameterTool propertiesConfig, String topic) {
        return KafkaSink.<JSONObject>builder()
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER))
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new JSONObjectSchema())
                                .build())
                .setKafkaProducerConfig(KafkaConfigPlus.getKafkaSinkProp())
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
    }

    public static KafkaSink<DwdDataBean> getRetryKafkaSink(ParameterTool propertiesConfig, String topic) {
        return KafkaSink.<DwdDataBean>builder()
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER))
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new DwdDataBeanSchema())
                                .build())
                .setKafkaProducerConfig(KafkaConfigPlus.getKafkaSinkProp())
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
    }

    public static KafkaSource<String> getKafkaSource(ParameterTool propertiesConfig, String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setProperty("partition.discovery.interval.ms", "10000")
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SOURCE_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(topic)
                )
                .setGroupId(groupId)
                // TODO 修改成最后消费
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
    }

    public static KafkaSource<String> getKafkaSourceFromTimestamp(ParameterTool propertiesConfig, String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setProperty("partition.discovery.interval.ms", "10000")
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SOURCE_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(topic)
                )
                .setGroupId(groupId)
                // TODO 修改成最后消费
                .setStartingOffsets(OffsetsInitializer.timestamp(1752145800000L))
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
    }



    public static KafkaSource<String> getDistinctKafkaSource(ParameterTool propertiesConfig, String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setProperty("partition.discovery.interval.ms", "10000")
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(topic)
                )
                .setGroupId(groupId)
                // TODO 修改成最后消费
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
    }

    public static KafkaSource<String> getRetryKafkaSource(ParameterTool propertiesConfig, String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setProperty("partition.discovery.interval.ms", "10000")
                .setBootstrapServers(propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(topic)
                )
                .setGroupId(groupId)
                // TODO 修改成最后消费
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
    }
}
