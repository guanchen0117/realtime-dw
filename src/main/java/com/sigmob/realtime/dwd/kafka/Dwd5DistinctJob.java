package com.sigmob.realtime.dwd.kafka;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.*;
import com.sigmob.realtime.func.dws.ProcessDws5MapFunc;
import com.sigmob.realtime.keyselector.DwdDistinctUniqueKeySelector;
import com.sigmob.realtime.keyselector.DwsCick5UniqueKeySelector;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.KafkaUtils.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;

/**
 * @author: guanchen.yang
 * @date: 2025-03-05 11:27
 **/
@Slf4j
public class Dwd5DistinctJob {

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
//        FlinkUtils.setCheckPoint(env, propertiesConfig.get(DWD_HDFS_CHECKPOINT_PATH_5));
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
//        Source kafka topic
        KafkaSource<String> source = getDistinctKafkaSource(propertiesConfig,
                KAFKA_SINK_TOPIC_DWD_5,
                String.format(propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID), NUMBER_POINT_5));

        // Source -> kafka log
        DataStreamSource<String> dataStreamSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Dwd5 Normal Kafka Source");
        // filter click event
        SingleOutputStreamOperator<JSONObject> clickSource = dataStreamSource.flatMap(new ProcessDws5MapFunc());
        // distinct click event
        SingleOutputStreamOperator<JSONObject> clickDistinctSource = clickSource.keyBy(new DwsCick5UniqueKeySelector()).process(new KeyedProcessFunction<DwsClick5DataUniqueKey, JSONObject, JSONObject>() {
            @Override
            public void processElement(JSONObject value, KeyedProcessFunction<DwsClick5DataUniqueKey, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                try {
                    Jedis jedis = new Jedis(propertiesConfig.get(REDIS_HOST), Integer.parseInt(propertiesConfig.get(REDIS_PORT)), Integer.parseInt(propertiesConfig.get(REDIS_TIMEOUT)));
                    jedis.auth(propertiesConfig.get(REDIS_AUTH));
                    String redisKey = String.format(propertiesConfig.get(DWD_CLICK_DISTINCT_5_REDIS_KEY),
                            value.getOrDefault(AD_SOURCE_CHANNEL_KEY, "1000"),
                            value.getString(REQUEST_ID_KEY),
                            value.getOrDefault(VID_KEY, value.getString(REQUEST_ID_KEY)),
                            value.getOrDefault(AD_INFO_CLICK_AREA_KEY, "-"),
                            value.getOrDefault(AD_INFO_CLICK_SCENE_KEY, "-")
                    );
                    JSONObject widenJSONMap = new JSONObject(value);
                    if (!jedis.exists(redisKey.getBytes())) {
                        jedis.set(redisKey, "");
                        jedis.expire(redisKey, 60 * 60);
                        out.collect(widenJSONMap);
                    }
                } catch (Exception e) {
                    System.out.println("Distinct 5 point error");
                }
            }
        });
        // widen click event
        SingleOutputStreamOperator<JSONObject> processSink = clickDistinctSource.keyBy(new DwdDistinctUniqueKeySelector()).process(new KeyedProcessFunction<DwdDataUniqueKey, JSONObject, JSONObject>() {
            @Override
            public void processElement(JSONObject value, KeyedProcessFunction<DwdDataUniqueKey, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
                try {
                    Jedis jedis = new Jedis(propertiesConfig.get(REDIS_HOST), Integer.parseInt(propertiesConfig.get(REDIS_PORT)), Integer.parseInt(propertiesConfig.get(REDIS_TIMEOUT)));
                    jedis.auth(propertiesConfig.get(REDIS_AUTH));
                    String redisKey = String.format(propertiesConfig.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY),
                            value.getString(REQUEST_ID_KEY),
                            value.getOrDefault(VID_KEY, value.getString(REQUEST_ID_KEY)),
                            value.getOrDefault(AD_SOURCE_CHANNEL_KEY, "1000")
                    );
                    JSONObject widenJSONMap = new JSONObject(value);
                    if (jedis.exists(redisKey.getBytes())) {
                        Map<String, String> widenMap = bytesToMap(jedis.get(redisKey.getBytes())) == null ? new HashMap<>() : bytesToMap(jedis.get(redisKey.getBytes()));
                        widenJSONMap.put(SSP_PLACEMENT_ID_KEY, widenMap.getOrDefault(SSP_PLACEMENT_ID_KEY, null));
                        widenJSONMap.put(API_APP_ID_KEY, widenMap.getOrDefault(API_APP_ID_KEY, null));
                        widenJSONMap.put(API_PLACEMENT_ID_KEY, widenMap.getOrDefault(API_PLACEMENT_ID_KEY, null));
                        widenJSONMap.put(DEVICE_SYSTEM_VERSION_KEY, widenMap.getOrDefault(DEVICE_SYSTEM_VERSION_KEY, null));
                    }
                    out.collect(widenJSONMap);

                } catch (Exception e) {
                    out.collect(value);
                }
            }
        });

        // get kafkaSink
        KafkaSink<JSONObject> normal5ClickSink = getKafkaSink(propertiesConfig, propertiesConfig.get(KAFKA_SINK_TOPIC_CLICK_DATA_5));
        // sink
        processSink.sinkTo(normal5ClickSink);

        // end
        env.execute("RealTimeDws-Distinct-5");
    }


}
