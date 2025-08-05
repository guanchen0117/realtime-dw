package com.sigmob.realtime;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.sigmob.realtime.utils.GzipRedisCodec;
import com.sigmob.realtime.utils.StringByteArrayCodec;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.time.DateUtils;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-04-11 15:42
 **/
public class TestInfomation {
//    private static final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

    public static void main(String[] args) throws Exception {

        String redisKey = args[0];

        GenericObjectPoolConfig<StatefulRedisConnection<String, byte[]>> poolConfig =
                new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(100);
        poolConfig.setMaxIdle(80);
        poolConfig.setTestOnBorrow(false);
        poolConfig.setTestOnReturn(false);
        poolConfig.setTestWhileIdle(true);

        RedisURI redisNew = RedisURI.builder()
                .withHost("r-2ze5e9zajnxspd5vrd.redis.rds.aliyuncs.com")
                .withPort(6379)
                .withPassword("Sigmob123!")
                .withTimeout(Duration.of(1, ChronoUnit.SECONDS))
                .build();
        RedisClient redisClient = RedisClient.create(redisNew);
        StatefulRedisConnection<String, byte[]> connect = redisClient.connect(new StringByteArrayCodec());
        RedisAsyncCommands<String, byte[]> async = connect.async();

        System.out.println("当前时间戳：" + System.currentTimeMillis());

        Map<String, String> widen3Map = bytesToMap(async.get(redisKey).get()) == null ? new HashMap<>() : bytesToMap(async.get(redisKey).get());

        System.out.println("当前时间戳：" + System.currentTimeMillis());
        System.out.println(widen3Map);
//        HashMap<String, String> rawData = new HashMap<>();
//        rawData.put("source","3");
//        rawData.put("ad_source_channel","2047");
//        rawData.put("layer_id","100,910,101");
//        rawData.put("algorithm_id","a,100,101");
//        rawData.put("experiment_id","b,100,101");
//        rawData.put("experiment_bucket_type","c,100,101");
//        rawData.put("experiment_bucket_id","d,100,101");
//        System.out.println(processAlgPayload(rawData));
//        if ("1000".equals(rawData.getOrDefault(AD_SOURCE_CHANNEL_KEY, "-"))) {
//            rawData.putAll(processAlgPayload(rawData));
//        }
//        System.out.println(rawData);

    }

    public static List<Map<String, String>> processInformationMessage(Map<String, String> rawDataPayload) {
        List<Map<String, String>> result = new ArrayList<>();
        if (rawDataPayload.containsKey(INFORMATION_FLOW_KEY)) {
            JSONArray channelJSONArray = JSONArray.parseArray(rawDataPayload.get(INFORMATION_FLOW_KEY));
            for (Object o : channelJSONArray.toArray()) {
                HashMap<String, String> tempPayload = new HashMap<>(rawDataPayload);
                JSONObject channelJO = (JSONObject) o;
                int dspRequestAdCount = Integer.parseInt(channelJO.getOrDefault(INFORMATION_FLOW_DSP_REQUEST_AD_COUNT, 1).toString());
                for (Map.Entry<String, Object> entry : channelJO.entrySet()) {
                    if (!INFORMATION_FLOW_AD_LIST.equals(entry.getKey())) {
                        tempPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                    }
                }
                // 请求有返回
                String adListStr = channelJO.containsKey(INFORMATION_FLOW_AD_LIST) ? channelJO.getString(INFORMATION_FLOW_AD_LIST) : "";
                JSONArray adListJA = JSONArray.parseArray(adListStr);
                int size = adListJA == null ? 0 : adListJA.size();
                if (adListJA != null) {
                    for (Object o1 : adListJA.toArray()) {
                        JSONObject adListJO = (JSONObject) o1;
                        HashMap<String, String> tempResPayload = new HashMap<>(tempPayload);
                        for (Map.Entry<String, Object> entry : adListJO.entrySet()) {
                            tempResPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                        }
                        tempResPayload.put(RESPONSE_KEY, "1");
                        result.add(tempResPayload);
                    }
                }
                for (int i = 0; i < dspRequestAdCount - size; i++) {
                    HashMap<String, String> tempResPayload = new HashMap<>(tempPayload);
                    tempResPayload.put(VID_KEY, tempPayload.get(REQUEST_ID_KEY) + "_" + i);
                    tempResPayload.put(RESPONSE_KEY, "0");
                    result.add(tempResPayload);
                }
            }
        } else {
            result.add(rawDataPayload);
        }
        return result;
    }

    public static Map<String, String> processAlgPayload(Map<String, String> rawData) {
        Map<String, String> algDataMap = new HashMap<>(rawData);
        Map<String, Integer> layerMap = new HashMap<>();
        if (rawData.getOrDefault(LAYER_ID_KEY, "-").contains(ALGORITHM_SEPARATOR)) {
            String layerId = String.valueOf(rawData.get(LAYER_ID_KEY));
            String[] layers = layerId.split(ALGORITHM_SEPARATOR);
            // find 910 index
            for (int i = 0; i < layers.length; i++) {
                if (layers[i].equals("910"))
                    layerMap.put(layers[i], i);
            }
            // From index unfold all alg column
            if (layerMap.keySet().size() > 0) {
                Integer index = layerMap.get("910");
                if (rawData.getOrDefault(LAYER_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(LAYER_ID_KEY + ALGORITHM_SUFFIX, rawData.get(LAYER_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_ID_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_BUCKET_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_BUCKET_ID_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_BUCKET_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_BUCKET_TYPE_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_BUCKET_TYPE_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_BUCKET_TYPE_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(ALGORITHM_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(ALGORITHM_ID_KEY + ALGORITHM_SUFFIX, rawData.get(ALGORITHM_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);
            }
        }
        return algDataMap;
    }
}
