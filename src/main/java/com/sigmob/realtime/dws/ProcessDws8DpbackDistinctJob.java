package com.sigmob.realtime.dws;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.func.dws.ProcessDwdDpbackDistinctFunc;
import com.sigmob.realtime.func.dws.ProcessDwdEventDistinctFunc;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.CONFIG_ENV_PARAMS_CONSTANT;
import static com.sigmob.realtime.utils.KafkaUtils.getDistinctKafkaSource;
import static com.sigmob.realtime.utils.KafkaUtils.getKafkaSink;

/**
 * 8号点数据逻辑去重
 * @author: guanchen.yang
 * @date: 2023-03-17 15:54
 **/
@Slf4j
public class ProcessDws8DpbackDistinctJob {
    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified");
            return;
        }

        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        // program entry
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(propertiesConfig);
//        FlinkUtils.setCheckPoint(env, propertiesConfig.get(DWS_EVENT_DISTINCT_CHECKPOINT_PATH_8));
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // source dwd 8
        KafkaSource<String> source = getDistinctKafkaSource(propertiesConfig,
                KAFKA_SINK_TOPIC_DWD_8,
                propertiesConfig.get(KAFKA_SOURCE_DWD_DPBACK_DISTINCT_GROUP_ID));

        // sink dwd event distinct 8
        KafkaSink<JSONObject> distinctDpback8Sink =
                getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_QIHANG_DPBACK));


        // Map distinct ｜ Sink to new topic
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd8 Event Distinct Kafka Source")
                .flatMap(new ProcessDwdDpbackDistinctFunc(propertiesConfig))
                .sinkTo(distinctDpback8Sink);

        // end
        env.execute("RealTimeDwd-8-Distinct");

    }
}
