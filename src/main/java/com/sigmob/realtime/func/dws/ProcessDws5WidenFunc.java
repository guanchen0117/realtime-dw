//package com.sigmob.realtime.func.dws;
//
//import com.alibaba.fastjson.JSONObject;
//import com.sigmob.realtime.bean.Dws5ClickDataBean;
//import com.sigmob.realtime.keyselector.DwdDistinctUniqueKeySelector;
//import org.apache.flink.api.java.utils.ParameterTool;
//import org.apache.flink.configuration.Configuration;
//import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
//import org.apache.flink.util.Collector;
//import redis.clients.jedis.Jedis;
//
//import java.util.HashMap;
//import java.util.Map;
//
//import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
//import static com.sigmob.realtime.constant.CommonConstant.*;
//import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;
//
///**
// * @author: guanchen.yang
// * @date: 2025-03-05 14:29
// **/
//public class ProcessDws5WidenFunc extends KeyedProcessFunction<DwdDistinctUniqueKeySelector, JSONObject, Dws5ClickDataBean> {
//
//
//    private final ParameterTool params;
//
//
//    public ProcessDws5WidenFunc(ParameterTool params) {
//        this.params = params;
//    }
//
//    @Override
//    public void open(Configuration parameters) throws Exception {
//        super.open(parameters);
//    }
//
//    @Override
//    public void close() throws Exception {
//        super.close();
//    }
//
//    @Override
//    public void processElement(JSONObject value, KeyedProcessFunction<DwdDistinctUniqueKeySelector, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
//        try {
//            Jedis jedis = new Jedis(params.get(REDIS_HOST), Integer.parseInt(params.get(REDIS_PORT)), Integer.parseInt(params.get(REDIS_TIMEOUT)));
//            jedis.auth(params.get(REDIS_AUTH));
//            String redisKey = String.format(params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY),
//                    value.getString(REQUEST_ID_KEY),
//                    value.getOrDefault(VID_KEY, value.getString(REQUEST_ID_KEY)),
//                    value.getOrDefault(AD_SOURCE_CHANNEL_KEY, "1000")
//            );
//            Map<String, String> widenJSONMap = new HashMap<>();
//            if (jedis.exists(redisKey.getBytes())) {
//                Map<String, String> widenMap = bytesToMap(jedis.get(redisKey.getBytes())) == null ? new HashMap<>() : bytesToMap(jedis.get(redisKey.getBytes()));
//                widenJSONMap.put(SSP_PLACEMENT_ID_KEY, widenMap.getOrDefault(SSP_PLACEMENT_ID_KEY, null));
//                widenJSONMap.put(API_APP_ID_KEY, widenMap.getOrDefault(API_APP_ID_KEY, null));
//                widenJSONMap.put(API_PLACEMENT_ID_KEY, widenMap.getOrDefault(API_PLACEMENT_ID_KEY, null));
//                widenJSONMap.put(DEVICE_SYSTEM_VERSION_KEY, widenMap.getOrDefault(DEVICE_SYSTEM_VERSION_KEY, null));
//            }
//            Dws5ClickDataBean dws5ClickDataBean = new Dws5ClickDataBean(widenJSONMap);
//            out.collect(dws5ClickDataBean);
//
//        } catch (Exception e) {
//            out.collect(new Dws5ClickDataBean(value));
//        }
//
//    }
//}
