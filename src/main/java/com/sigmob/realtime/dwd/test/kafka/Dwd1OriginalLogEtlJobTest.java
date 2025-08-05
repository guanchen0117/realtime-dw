package com.sigmob.realtime.dwd.test.kafka;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.MetaDataConfigBean;
import com.sigmob.realtime.func.dwd.DwdOriginalLogFlatMapFunc;
import com.sigmob.realtime.func.dwd.ProcessBroadCastDwdDataFunc;
import com.sigmob.realtime.func.dwd.ProcessDwdData1Func;
import com.sigmob.realtime.source.DwdMetaDataBroadcastSource;
import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

import java.io.File;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.KafkaUtils.getKafkaSource;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 15:57
 **/
@Slf4j
public class Dwd1OriginalLogEtlJobTest {
    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified");
            return;
        }
        String dwdMetaSql = FileUtils
                .readFileToString(new File(params.get(META_DQL_PATH)))
                .replace("$numberPoint", NUMBER_POINT_1);
        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        // program entry
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(propertiesConfig);
        FlinkUtils.setCheckPoint(env, propertiesConfig.get(DWD_HDFS_CHECKPOINT_PATH_1));
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        // 广播流的描述器
        MapStateDescriptor<String, MetaDataConfigBean> metaDataConfigDescriptor =
                new MapStateDescriptor<>(String.format(META_DATA_CONFIG_MAP_STATE_KEY, NUMBER_POINT_1),
                        BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(MetaDataConfigBean.class));


        // 侧边流描述器
        OutputTag<DwdDataBean> unusualData = new OutputTag<>("side-out-unusual-1", TypeInformation.of(DwdDataBean.class));

        KafkaSource<String> source = getKafkaSource(propertiesConfig,
                KAFKA_SOURCE_DWD_TOPIC_DWD_1,
                String.format(propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID), NUMBER_POINT_1));

        // Source -> kafka log
        DataStreamSource<String> dataStreamSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd1 Normal Kafka Source");
        // 广播变量
        BroadcastStream<MetaDataConfigBean> metaDataConfigBroadcastSource =
                env.addSource(new DwdMetaDataBroadcastSource(propertiesConfig, dwdMetaSql))
                        .name("DwdMetaDataBroadcastSource1")
                        .uid("DwdMetaDataBroadcastSource1")
                        .broadcast(metaDataConfigDescriptor);
        // Map -> payload Map<String, String>
        SingleOutputStreamOperator<Map<String, String>> payloadSource =
                dataStreamSource.map((MapFunction<String, Map<String, String>>) s -> JSON.parseObject(s, new TypeReference<Map<String, String>>(){}));

        // BroadCastProcess Map
        SingleOutputStreamOperator<DwdDataConfigBean> broadcastStream =
                payloadSource.connect(metaDataConfigBroadcastSource)
                        .process(new ProcessBroadCastDwdDataFunc(metaDataConfigDescriptor, NUMBER_POINT_1))
                        .name("broadcastStream5").uid("broadcastStream1");
//        broadcastStream.print("broadcast");

        // 正常流
        broadcastStream.process(new ProcessDwdData1Func(propertiesConfig, unusualData));
//                .process(new ProcessDwdData1Func(propertiesConfig, unusualData));

        // end
        env.execute("RealTimeDwd-1-To-Redis");
    }


}
