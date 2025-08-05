package com.sigmob.realtime.func;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.C1DwdDataBean;
import com.sigmob.realtime.utils.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-04-13 20:48
 **/
@Slf4j
public class OriginalLogFlatMapFunc extends RichFlatMapFunction<String, C1DwdDataBean> {

//    private JedisPool jedisPool;

    private Jedis jedis;

    private ParameterTool params;

    public OriginalLogFlatMapFunc(ParameterTool params) {
        this.params = params;
    }

    private static final String[] layers = {"910"};


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        JedisUtils.init(params);
    }

    @Override
    public void close() throws Exception {
        super.close();
//        jedisPool.close();
//        JedisUtils.close();
    }

    @Override
    public void flatMap(String value, Collector<C1DwdDataBean> out) throws Exception {
        // 规则过滤
        if (StringUtilsPlus.isBlank(value)) {
            return;
        }

        JSONObject tmpJsonObject = null;
        try {
            tmpJsonObject = JSONObject.parseObject(value);
        } catch (Exception e) {
            log.error(" ERROR LOG : " + value);
            e.printStackTrace();
        }

        if (tmpJsonObject == null) {
            return;
        }
        if (!tmpJsonObject.containsKey("message")) {
            return;
        }

        // 对数据进行解析
        String message = tmpJsonObject.getString("message");
        List<Map<String, String>> formatList = SimpleDataFormatter.format(message);
        for (Map<String, String> payload : formatList) {
            if (payload == null) {
                continue;
            }
            // 过滤非直投的数据
            if (!"1000".equals(payload.get("ad_source_channel"))) {
                continue;
            }
            // 根据层ID将数据转化成Bean
            for (C1DwdDataBean c1DwdDataBean : processC1DwdData(payload)) {

                // 激活、吊起事件去重, 点击曝光事件数据存储
                if (LOG_8.equals(c1DwdDataBean.getSource())) {
                    String redisKey = String.format(C1_REDIS_CATEGORY_KEY, c1DwdDataBean.getCategory(), c1DwdDataBean.getVid());
                    if (ACTIVE_EVENT.equals(c1DwdDataBean.getCategory()) || DPBACK_EVENT.equals(c1DwdDataBean.getCategory())) {
                        try {
                            jedis = JedisUtils.getJedisResource(DEFAULT_POOL_NAME);
                            if (!jedis.exists(redisKey.getBytes())) {
                                jedis.setex(redisKey.getBytes(), params.getInt(C1_DISTINCT_EVENT_DATA_EXPIRE_TIME), "1".getBytes());
                                out.collect(c1DwdDataBean);
                            }
                        } catch (Exception e) {
                            log.error("Process map c1Dwd error: " + e.getMessage());
                            SkyBookUtils.sendMessage(params.get(C1_SKY_BOOK_ROBOT_TOKEN), "C1", DateUtilsPlus.getNowTime(), "Process map c1Dwd error: " + e.getMessage());
                            e.printStackTrace();
                        } finally {
                            if (jedis != null) {
                                jedis.close();
                            }
                        }
                    } else {
                        out.collect(c1DwdDataBean);
                    }
                } else {
                    out.collect(c1DwdDataBean);
                }


            }

        }

    }

    /**
     * 按照层ID对算法相关的数据进行行专列
     *
     * @param payload
     * @return
     */
    private static List<C1DwdDataBean> processC1DwdData(Map<String, String> payload) {
        ArrayList<C1DwdDataBean> c1DwdDataBeans = new ArrayList<>();
        for (String layer : layers) {
            C1DwdDataBean c1DwdDataBean = new C1DwdDataBean(payload);
            if (c1DwdDataBean.getLayer_id().contains(layer)) {
                c1DwdDataBean.setLayer_id(layer);
                if (c1DwdDataBean.getAlgorithm_id().contains(","))
                    c1DwdDataBean.setAlgorithm_id(handleAlgorithmData(c1DwdDataBean.getAlgorithm_id(), layer).get(layer));
                if (c1DwdDataBean.getAlgorithm_version().contains(","))
                    c1DwdDataBean.setAlgorithm_version(handleAlgorithmData(c1DwdDataBean.getAlgorithm_version(), layer).get(layer));
                if (c1DwdDataBean.getExperiment_id().contains(","))
                    c1DwdDataBean.setExperiment_id(handleAlgorithmData(c1DwdDataBean.getExperiment_id(), layer).get(layer));
                if (c1DwdDataBean.getExperiment_bucket_id().contains(","))
                    c1DwdDataBean.setExperiment_bucket_id(handleAlgorithmData(c1DwdDataBean.getExperiment_bucket_id(), layer).get(layer));
                if (c1DwdDataBean.getExperiment_bucket_type().contains(","))
                    c1DwdDataBean.setExperiment_bucket_type(handleAlgorithmData(c1DwdDataBean.getExperiment_bucket_type(), layer).get(layer));
            }

            c1DwdDataBeans.add(c1DwdDataBean);

        }
        return c1DwdDataBeans;
    }

    /**
     * common
     * 获取算法相关字段每个数据的映射
     *
     * @param algorithmInfo
     * @param layerId
     * @return
     */
    private static Map<String, String> handleAlgorithmData(String algorithmInfo, String layerId) {
        HashMap<String, String> algorithmMap = new HashMap<>();
        if (algorithmInfo != null) {
            Map<String, Integer> layerMap = obtainLayerMap(layerId);

            for (String layer : layers) {
                algorithmMap.put(layer, algorithmInfo.split(",")[layerMap.get(layer)]);
            }
        }
        return algorithmMap;
    }

    /**
     * 处理实验层
     *
     * @param layerId
     * @return
     */
    private static Map<String, Integer> obtainLayerMap(String layerId) {
        Map<String, Integer> layerMap = new HashMap<>();
        if (layerId != null) {
            String[] layers = layerId.split(",");
            for (int i = 0; i < layers.length; i++) {
                layerMap.put(layers[i], i);
            }
        }

        return layerMap;
    }


}
