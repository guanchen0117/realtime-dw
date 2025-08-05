package com.sigmob.realtime.dws;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.func.dws.ProcessDwdEventDistinctFunc;
import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.conf.DwdPropertiesConfig.KAFKA_SOURCE_DWD_GROUP_ID;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.KafkaUtils.*;

/**
 * 8号点数据逻辑去重
 *
 * @author: guanchen.yang
 * @date: 2023-03-17 15:54
 **/
@Slf4j
public class ProcessDws8EventDistinctJob {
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
                propertiesConfig.get(KAFKA_SOURCE_DWD_EVENT_DISTINCT_GROUP_ID));

        // sink dwd event distinct 8
        KafkaSink<JSONObject> distinctEvent8Sink =
                getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_DWD_EVENT_DISTINCT_8));


        // Map distinct ｜ Sink to new topic
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd8 Event Distinct Kafka Source")
                .filter(new RichFilterFunction<String>() {
                    @Override
                    public boolean filter(String value) throws Exception {
                        try {
                            List<String> distinctEventBlackList = Arrays.asList("open_deeplink_failed",
                                    "skip", "play_quarter", "play_two_quarters", "play_three_quarters", "show",
                                    "video_start");
                            JSONObject dwdSource8 = JSONObject.parseObject(value);
                            String category = dwdSource8.getString(CATEGORY_KEY);
                            return !distinctEventBlackList.contains(category);
                        } catch (Exception e) {
                            return false;
                        }
                    }
                })
                .keyBy(new KeySelector<String, String>() {
                    @Override
                    public String getKey(String value) throws Exception {
                        JSONObject dwdSource8 = JSONObject.parseObject(value);
                        String category = dwdSource8.getString(CATEGORY_KEY);
                        String vid = ANALYSIS_CLOSE_CARD_VALUE.equals(dwdSource8.getString(ANALYSIS_CLOSE_CARD_KEY))
                                ? dwdSource8.getString(REQUEST_ID_KEY) :
                                dwdSource8.getString(VID_KEY);
                        return String.format(propertiesConfig.get(DWD_EVENT_DISTINCT_8_REDIS_KEY), category, vid);
                    }
                })
                .process(new ProcessDwdEventDistinctFunc(propertiesConfig))
                .sinkTo(distinctEvent8Sink);

        // end
        env.execute("RealTimeDwd-8-Distinct");

    }
}
