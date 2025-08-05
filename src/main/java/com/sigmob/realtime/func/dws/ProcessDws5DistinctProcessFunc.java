package com.sigmob.realtime.func.dws;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.keyselector.DwdDistinctUniqueKeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;

/**
 * @author: guanchen.yang
 * @date: 2025-03-05 14:29
 **/
public class ProcessDws5DistinctProcessFunc extends KeyedProcessFunction<DwdDistinctUniqueKeySelector, JSONObject, JSONObject> {


    private ParameterTool params;

    public ProcessDws5DistinctProcessFunc(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void processElement(JSONObject value, KeyedProcessFunction<DwdDistinctUniqueKeySelector, JSONObject, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
        try {
            Jedis jedis = new Jedis(params.get(REDIS_HOST), Integer.parseInt(params.get(REDIS_PORT)), Integer.parseInt(params.get(REDIS_TIMEOUT)));
            jedis.auth(params.get(REDIS_AUTH));
            String redisKey = String.format(params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY),
                    value.getString(REQUEST_ID_KEY),
                    value.getOrDefault(VID_KEY, value.getString(REQUEST_ID_KEY)),
                    value.getOrDefault(AD_SOURCE_CHANNEL_KEY, "1000")
            );


            out.collect(value);

        } catch (Exception e) {

        }


    }
}
