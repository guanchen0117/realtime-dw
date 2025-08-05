package com.sigmob.realtime.dwd.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdUnusualDataBean;
import com.sigmob.realtime.bean.MetaDataConfigBean;
import com.sigmob.realtime.func.dwd.*;
import com.sigmob.realtime.keyselector.DwdDataUniqueKeySelector;
import com.sigmob.realtime.keyselector.DwdRetryDataUniqueKeySelector;
import com.sigmob.realtime.source.DwdMetaDataBroadcastSource;
import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.File;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.conf.PropertiesConfig.KAFKA_REALTIME_DWD_RETRY_GROUP_ID;
import static com.sigmob.realtime.conf.PropertiesConfig.KAFKA_SOURCE_BOOTSTRAP_SERVER;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.KafkaUtils.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 15:57
 **/
@Slf4j
public class Dwd8OriginalLogEtlJob {
    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified");
            return;
        }
        String dwdMetaSql = FileUtils
                .readFileToString(new File(params.get(META_DQL_PATH)))
                .replace("$numberPoint", NUMBER_POINT_8);
        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        // program entry
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(propertiesConfig);
//        FlinkUtils.setCheckPoint(env, propertiesConfig.get(DWD_HDFS_CHECKPOINT_PATH_8));
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);


        // 广播流的描述器
        MapStateDescriptor<String, MetaDataConfigBean> metaDataConfigDescriptor =
                new MapStateDescriptor<>(String.format(META_DATA_CONFIG_MAP_STATE_KEY, NUMBER_POINT_8),
                        BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(MetaDataConfigBean.class));

        // 侧边流描述器
        OutputTag<DwdDataBean> unusualData = new OutputTag<>("side-out-unusual-8", TypeInformation.of(DwdDataBean.class));
        OutputTag<JSONObject> odsTestOutData = new OutputTag<>("ods-side-out-8", TypeInformation.of(JSONObject.class));

        OutputTag<DwdDataBean> retryUnusualData = new OutputTag<>("side-out-unusual-retry-8", TypeInformation.of(DwdDataBean.class));
        OutputTag<DwdDataBean> retryNormalData = new OutputTag<>("side-out-normal-retry-8", TypeInformation.of(DwdDataBean.class));
        KafkaSource<String> source = getKafkaSource(propertiesConfig,
                KAFKA_SOURCE_DWD_TOPIC_DWD_8,
                String.format(propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID), NUMBER_POINT_8));

        KafkaSource<String> retrySource = getRetryKafkaSource(propertiesConfig, KAFKA_SINK_TOPIC_DWD_DATA_RETRY_8,
                String.format(propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID) + "_%s", NUMBER_POINT_8, "retry8"));


        // Source -> kafka log
        DataStreamSource<String> dataStreamSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd3 Normal Kafka Source");
        DataStreamSource<String> retryDataStreamSource = env.fromSource(retrySource, WatermarkStrategy.noWatermarks(), "DWD3 Retry Kafka Source");
        // 广播变量
        BroadcastStream<MetaDataConfigBean> metaDataConfigBroadcastSource =
                env.addSource(new DwdMetaDataBroadcastSource(propertiesConfig, dwdMetaSql))
                        .name("DwdMetaDataBroadcastSource8")
                        .uid("DwdMetaDataBroadcastSource8")
                        .broadcast(metaDataConfigDescriptor);
        // Map -> retry
        SingleOutputStreamOperator<DwdDataBean> retryDataStream8 = retryDataStreamSource.flatMap(new RichFlatMapFunction<String, DwdDataBean>() {
            @Override
            public void flatMap(String value, Collector<DwdDataBean> out) throws Exception {
                out.collect(JSON.parseObject(value, DwdDataBean.class));
            }
        });
        // Map -> payload Map<String, String>
        SingleOutputStreamOperator<Map<String, String>> payloadSource =
                dataStreamSource.flatMap(new DwdOriginalLogFlatMapFunc()).process(new ProcessFunction<Map<String, String>, Map<String, String>>() {
                    @Override
                    public void processElement(Map<String, String> value, Context ctx, Collector<Map<String, String>> out) throws Exception {
                        if (propertiesConfig.getInt(TEST_FLOW_DATA_CONTROL) > 0) {
                            int hash = value.getOrDefault(REQUEST_ID_KEY, "0").hashCode();
                            if (((Math.floorMod(hash, propertiesConfig.getInt(TEST_FLOW_DATA_CONTROL))) >= 900 && (Math.floorMod(hash, propertiesConfig.getInt(TEST_FLOW_DATA_CONTROL))) <= 910)) {
                                JSONObject jsonObject = new JSONObject();
                                value.forEach(jsonObject::put);
                                ctx.output(odsTestOutData, jsonObject);
                            }
                        }
                        out.collect(value);
                    }
                });
        // BroadCastProcess Map
        SingleOutputStreamOperator<DwdDataConfigBean> broadcastStream = payloadSource.connect(metaDataConfigBroadcastSource)
                .process(new ProcessBroadCastDwdDataFunc(metaDataConfigDescriptor, NUMBER_POINT_8))
                .name("broadcastStream8").uid("broadcastStream8");

        // 正常流
        SingleOutputStreamOperator<DwdDataBean> normalDataStream = broadcastStream
                .keyBy(new DwdDataUniqueKeySelector())
                .process(new ProcessDwdDataFunc(propertiesConfig, unusualData));

//        normalDataStream.print("normalDataStream");

        // 侧边流处理
        SingleOutputStreamOperator<DwdDataBean> retrySideOutDataStream = normalDataStream.getSideOutput(unusualData)
                .keyBy(new DwdRetryDataUniqueKeySelector())
                .window(TumblingProcessingTimeWindows.of(Time.seconds(60L)))
                .process(new ProcessDwdUnusualData8WindowFunc(propertiesConfig, retryNormalData));


        // 重试流处理
        SingleOutputStreamOperator<DwdDataBean> retryUnusualSideOutDataStream = retryDataStream8.keyBy(new DwdRetryDataUniqueKeySelector())
                .window(TumblingProcessingTimeWindows.of(Time.seconds(60L)))
                .process(new ProcessDwdUnusualData8WindowFunc(propertiesConfig, retryUnusualData));

        // 获取kafkaSink
        KafkaSink<JSONObject> normal8Sink = getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_DWD_8));
        KafkaSink<JSONObject> test8Sink = getKafkaSink(propertiesConfig, propertiesConfig.get(TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_8));
        // 测试流Sink
        payloadSource.getSideOutput(odsTestOutData).sinkTo(test8Sink);

        // 正常流sink
        normalDataStream.flatMap(new ProcessCommonFunc()).sinkTo(normal8Sink);

        // 侧边正常流sink
        retrySideOutDataStream.flatMap(new ProcessCommonFunc()).sinkTo(normal8Sink);

        // 侧边异常流sink
        retryUnusualSideOutDataStream.flatMap(new ProcessCommonFunc()).sinkTo(normal8Sink);

        KafkaSink<DwdDataBean> retrySink = getRetryKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_DWD_DATA_RETRY_8));

        // 重试的流下发重试的Topic
        retrySideOutDataStream.getSideOutput(retryNormalData).sinkTo(retrySink);
        retryUnusualSideOutDataStream.getSideOutput(retryUnusualData).sinkTo(retrySink);

        // end
        env.execute("RealTimeDwd-8");


    }


}
