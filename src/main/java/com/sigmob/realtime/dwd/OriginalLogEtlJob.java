package com.sigmob.realtime.dwd;

import com.alibaba.fastjson.JSON;
import com.sigmob.realtime.bean.C1DwdDataBean;
import com.sigmob.realtime.bean.C1DwdDataBeanSchema;
import com.sigmob.realtime.conf.KafkaConfigPlus;
import com.sigmob.realtime.func.HandleC1DataProcessFunc;
import com.sigmob.realtime.func.HandleUnusualWindowFunction;
import com.sigmob.realtime.func.OriginalLogFlatMapFunc;
import com.sigmob.realtime.keyselector.C1DwdDataUniqueKeySelector;
import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-04-11 15:50
 **/
@Slf4j
public class OriginalLogEtlJob {
    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified  ");
            return;
        }

        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        // program entry
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(propertiesConfig);
        FlinkUtils.setCheckPoint(env, propertiesConfig.get(C1_DWD_HDFS_CHECKPOINT_PATH));


        // init StateDescriptor
        OutputTag<C1DwdDataBean> unusualData = new OutputTag<>("side-out-unusual", TypeInformation.of(C1DwdDataBean.class));
        OutputTag<C1DwdDataBean> retryUnusualData = new OutputTag<>("side-out-unusual-retry", TypeInformation.of(C1DwdDataBean.class));
        OutputTag<C1DwdDataBean> retryNormalData = new OutputTag<>("side-out-normal-retry", TypeInformation.of(C1DwdDataBean.class));

        //  ***** source *****
        // source  3、8
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(propertiesConfig.get(KAFKA_SOURCE_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(KAFKA_SOURCE_TOPIC_DATA_3), propertiesConfig.get(KAFKA_SOURCE_TOPIC_DATA_8))
                .setGroupId(propertiesConfig.get(KAFKA_REALTIME_DWD_GROUP_ID))
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        // 消费重试流
        KafkaSource<String> retrySource = KafkaSource.<String>builder()
                .setBootstrapServers(propertiesConfig.get(KAFKA_SOURCE_BOOTSTRAP_SERVER))
                .setTopics(propertiesConfig.get(KAFKA_SINK_TOPIC_C1_DWD_RETRY))
                .setGroupId(propertiesConfig.get(KAFKA_REALTIME_DWD_RETRY_GROUP_ID))
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();

        DataStreamSource<String> dataStreamSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Normal Kafka Source");
        DataStreamSource<String> retryKafkaSource = env.fromSource(retrySource, WatermarkStrategy.noWatermarks(), "Retry Kafka Source");

        // ****** map *******
        //  正常流数据map 1、数据规范化, 将数据处理成我们所需的数据 2、过滤掉非直投的数据
        SingleOutputStreamOperator<C1DwdDataBean> dataStream =
                dataStreamSource.flatMap(new OriginalLogFlatMapFunc(propertiesConfig));
        // 重试流数据map
        SingleOutputStreamOperator<C1DwdDataBean> mapSource =
                retryKafkaSource.flatMap(new RichFlatMapFunction<String, C1DwdDataBean>() {
                    @Override
                    public void flatMap(String value, Collector<C1DwdDataBean> out) throws Exception {
                        out.collect(JSON.parseObject(value, C1DwdDataBean.class));
                    }
                });

        // 正常流处理
        SingleOutputStreamOperator<C1DwdDataBean> processData =
                dataStream.keyBy(new C1DwdDataUniqueKeySelector())
                        .process(new HandleC1DataProcessFunc(unusualData, propertiesConfig));
        // 侧边流数据处理
        SingleOutputStreamOperator<C1DwdDataBean> outTagProcessData =
                processData.getSideOutput(unusualData)
                        .keyBy(new C1DwdDataUniqueKeySelector())
                        .window(TumblingProcessingTimeWindows.of(Time.seconds(60L)))
                        .process(new HandleUnusualWindowFunction(retryNormalData, propertiesConfig));

        // 重试流处理
        SingleOutputStreamOperator<C1DwdDataBean> retryProcessData = mapSource
                // 格式化成JavaBean
                .keyBy(new C1DwdDataUniqueKeySelector())
                .window(TumblingProcessingTimeWindows.of(Time.seconds(60L)))
                .process(new HandleUnusualWindowFunction(retryUnusualData, propertiesConfig));
        // ******* Sink ********
        // 匹配上的流以及正常的流落地到kafka中
        KafkaSink<C1DwdDataBean> normalSink = getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_C1_DWD));
        processData.sinkTo(normalSink).name("C1DwdSink2Kafka");
        outTagProcessData.sinkTo(normalSink).name("OutC1DwdSink2Kafka");
        // 重试流中正常数据下发
        retryProcessData.sinkTo(normalSink).name("RetryNormalDataSink2Kafka");

        // 重试的流下发到重试的topic中
        KafkaSink<C1DwdDataBean> retrySink = getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_C1_DWD_RETRY));
        outTagProcessData.getSideOutput(retryNormalData).sinkTo(retrySink).name("retryC1DwdSink2Kafka");
        // 重试流中重试数据下发
        retryProcessData.getSideOutput(retryUnusualData).sinkTo(retrySink).name("RetryOutTagC1DwdSink2Kafka");
//             end
        env.execute("C1RealTimeDwd");

    }


    public static KafkaSink<C1DwdDataBean> getKafkaSink(ParameterTool propertiesConfig, String topic) {
        return KafkaSink.<C1DwdDataBean>builder()
                .setBootstrapServers(propertiesConfig.get(KAFKA_SINK_BOOTSTRAP_SERVER))
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new C1DwdDataBeanSchema())
                                .build())
                .setKafkaProducerConfig(KafkaConfigPlus.getKafkaSinkProp())
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
    }


}

