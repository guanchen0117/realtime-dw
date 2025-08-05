package com.sigmob.realtime.func.dws;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.utils.DwdElseDistinctJedisUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.List;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2023-03-17 16:36
 **/
public class ProcessDwdDpbackDistinctFunc extends RichFlatMapFunction<String, JSONObject> {

    private Jedis jedis;

    private ParameterTool params;

    private static final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");


    public ProcessDwdDpbackDistinctFunc(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        DwdElseDistinctJedisUtils.init(params);
    }

    @Override
    public void flatMap(String s, Collector<JSONObject> collector) throws Exception {
        try {
            JSONObject dwdSource8 = JSONObject.parseObject(s);
            String adSourceChannel = dwdSource8.getOrDefault(AD_SOURCE_CHANNEL_KEY, "1000").toString();
            String category = dwdSource8.getString(CATEGORY_KEY);
            String vid = dwdSource8.getString(VID_KEY);
            List<String> qiHangChannelList = Arrays.asList("2205", "2191", "2330");
            if (qiHangChannelList.contains(adSourceChannel) && "dpback".equals(category)) {
                String adxTransformType = dwdSource8.getOrDefault(ADX_TRANSFORM_TYPE_KEY, "-").toString();
                Jedis jedis = new Jedis(params.get(DISTINCT_REDIS_HOST), Integer.parseInt(params.get(DISTINCT_REDIS_PORT)), Integer.parseInt(params.get(DISTINCT_REDIS_TIMEOUT)));
                jedis.auth(params.get(DISTINCT_REDIS_AUTH));
                String dpbackKey = String.format("qh_%s_%s", adxTransformType, vid);
                if (!jedis.exists(dpbackKey)) {
                    jedis.setex(dpbackKey, 24 * 60 * 60, "1");
                    collector.collect(dwdSource8);
                }
            }

//            collector.collect(dwdSource8);
//            jedis = DwdElseDistinctJedisUtils.getJedisResource(DISTINCT_DWD_REDIS_POOL_NAME);
//            String serverTime = dwdSource8.getString(SERVER_TIME_KEY);
//            String eventDate = StringUtils.substring(sdf.format(new Date()), 0, 10);
//            String latestTime = eventDate + " 23:59:59";
        } catch (Exception e) {
            e.printStackTrace();
        }
    }


    /**
     * 获取8号点在redis的去重key
     *
     * @param dwdSource8
     * @return
     */
    public String getDistinctEventKey(JSONObject dwdSource8, String redisKey) {
//        String serverTime = dwdSource8.getString(SERVER_TIME_KEY);
//        String eventDate = StringUtils.substring(serverTime, 0, 10);
        String category = dwdSource8.getString(CATEGORY_KEY);
//        String requestId = dwdSource8.getString(REQUEST_ID_KEY);
//        String adSourceChannel = dwdSource8.getString(AD_SOURCE_CHANNEL_KEY);
        String vid = ANALYSIS_CLOSE_CARD_VALUE.equals(dwdSource8.getString(ANALYSIS_CLOSE_CARD_KEY))
                ? dwdSource8.getString(REQUEST_ID_KEY) :
                dwdSource8.getString(VID_KEY);
        return String.format(redisKey, category, vid);
    }
}
