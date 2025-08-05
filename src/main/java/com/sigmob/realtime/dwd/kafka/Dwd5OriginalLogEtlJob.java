package com.sigmob.realtime.dwd.kafka;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.*;
import com.sigmob.realtime.func.dwd.DwdOriginalLogFlatMapFunc;
import com.sigmob.realtime.func.dwd.ProcessBroadCastDwdDataFunc;
import com.sigmob.realtime.func.dwd.ProcessCommonFunc;
import com.sigmob.realtime.func.dwd.ProcessDwdDataFunc;
import com.sigmob.realtime.keyselector.DwdDataUniqueKeySelector;
import com.sigmob.realtime.source.DwdMetaDataBroadcastSource;
import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.File;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessETL5.process5DataLog;
import static com.sigmob.realtime.utils.KafkaUtils.getKafkaSink;
import static com.sigmob.realtime.utils.KafkaUtils.getKafkaSource;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 15:57
 **/
@Slf4j
public class Dwd5OriginalLogEtlJob {
    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified");
            return;
        }
        String dwdMetaSql = FileUtils
                .readFileToString(new File(params.get(META_DQL_PATH)))
                .replace("$numberPoint", NUMBER_POINT_5);
        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        // program entry
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(propertiesConfig);
//        FlinkUtils.setCheckPoint(env, propertiesConfig.get(DWD_HDFS_CHECKPOINT_PATH_5));
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);


        // 广播流的描述器
        MapStateDescriptor<String, MetaDataConfigBean> metaDataConfigDescriptor =
                new MapStateDescriptor<>(String.format(META_DATA_CONFIG_MAP_STATE_KEY, NUMBER_POINT_5),
                        BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(MetaDataConfigBean.class));

        // 侧边流描述器
        OutputTag<DwdDataBean> unusualData = new OutputTag<>("side-out-unusual-5", TypeInformation.of(DwdDataBean.class));
        OutputTag<JSONObject> odsTestOutData = new OutputTag<>("ods-side-out-5", TypeInformation.of(JSONObject.class));

        KafkaSource<String> source = getKafkaSource(propertiesConfig,
                KAFKA_SOURCE_DWD_TOPIC_DWD_5,
                String.format(propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID), NUMBER_POINT_5));

        // Source -> kafka log
        DataStreamSource<String> dataStreamSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd5 Normal Kafka Source");
        // 广播变量
        BroadcastStream<MetaDataConfigBean> metaDataConfigBroadcastSource =
                env.addSource(new DwdMetaDataBroadcastSource(propertiesConfig, dwdMetaSql))
                        .name("DwdMetaDataBroadcastSource5")
                        .uid("DwdMetaDataBroadcastSource5")
                        .broadcast(metaDataConfigDescriptor);
        // Map -> payload Map<String, String>
        SingleOutputStreamOperator<Map<String, String>> payloadSource =
                dataStreamSource.flatMap(new DwdOriginalLogFlatMapFunc())
                        .process(new ProcessFunction<Map<String, String>, Map<String, String>>() {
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
                .process(new ProcessBroadCastDwdDataFunc(metaDataConfigDescriptor, NUMBER_POINT_5))
                .name("broadcastStream5").uid("broadcastStream5");


        // 正常流
        SingleOutputStreamOperator<JSONObject> normalDataStream = broadcastStream
                .process(new ProcessFunction<DwdDataConfigBean, DwdDataBean>() {
                    @Override
                    public void processElement(DwdDataConfigBean value, ProcessFunction<DwdDataConfigBean, DwdDataBean>.Context ctx, Collector<DwdDataBean> out) throws Exception {
                        Map<String, String> payloadSource = value.getPayload();
                        Map<String, List<DwdMetaData>> metaDataConfig = value.getMetaDataConfigBean().getMetaDataConfig();
                        out.collect(process5DataLog(payloadSource, metaDataConfig));
                    }
                })
                .flatMap(new ProcessCommonFunc());

        // 获取kafkaSink
        KafkaSink<JSONObject> normal5Sink = getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_DWD_5));
        KafkaSink<JSONObject> test5Sink = getKafkaSink(propertiesConfig, propertiesConfig.get(TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_5));
        // 测试流Sink
        payloadSource.getSideOutput(odsTestOutData).sinkTo(test5Sink);

        // 正常流sink
        normalDataStream.sinkTo(normal5Sink);

        // end
        env.execute("RealTimeDwd-5");
    }


}
