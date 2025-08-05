package com.sigmob.realtime.func.dwd;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.ApiPriceConfigBean;
import com.sigmob.realtime.process.ProcessCommon;
import com.sigmob.realtime.utils.StringUtilsPlus;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.MESSAGE_KEY;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 19:22
 **/
@Slf4j
public class Dwd8OriginalLogFlatMapFunc extends RichFlatMapFunction<ApiPriceConfigBean, Map<String, String>> {

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void flatMap(ApiPriceConfigBean apiPriceConfigBean, Collector<Map<String, String>> collector) throws Exception {
        String originalLog = apiPriceConfigBean.getPayload();
        JSONObject apiPrice = apiPriceConfigBean.getApiPriceKey();
        // 规则过滤
        if (StringUtilsPlus.isBlank(originalLog)) {
            return;
        }

        JSONObject originalLogJson = null;
        try {
            originalLogJson = JSONObject.parseObject(originalLog);
        } catch (Exception e) {
            log.error("Dwd error log: " + originalLog);
            e.printStackTrace();
        }
        if (originalLogJson == null) {
            return;
        }
        if (!originalLogJson.containsKey(MESSAGE_KEY)) {
            return;
        }
        List<Map<String, String>> payloadMap = ProcessCommon.format(originalLogJson.getString(MESSAGE_KEY), apiPrice);

        for (Map<String, String> payload : payloadMap) {
            collector.collect(payload);
//            //    TODO 取消1000的部署
//
//            if (!NUMBER_POINT_1.equals(payload.get(SOURCE_KEY))) {
//                int hash = payload.getOrDefault(REQUEST_ID_KEY,"0").hashCode();
//                if (((Math.floorMod(hash, 1000)) >= 900 && (Math.floorMod(hash, 1000)) <= 910))
//                    collector.collect(payload);
//            }
//
//            if (NUMBER_POINT_1.equals(payload.get(SOURCE_KEY))) {
//                collector.collect(payload);
//            }
        }

    }


    @Override
    public void close() throws Exception {
        super.close();
    }
}
