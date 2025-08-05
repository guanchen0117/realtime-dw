package com.sigmob.realtime.func.dwd;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdDataBean;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.IS_WIDEN_KEY;
import static com.sigmob.realtime.constant.CommonConstant.PAYLOAD_KEY;

/**
 * @author: guanchen.yang
 * @date: 2022-09-02 19:29
 **/
@Slf4j
public class ProcessCommonFunc extends RichFlatMapFunction<DwdDataBean, JSONObject> {

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        log.info("Init connect: 123456");
    }

    @Override
    public void flatMap(DwdDataBean dwdDataBean, Collector<JSONObject> collector) throws Exception {
        Map<String, String> dwdColumns = dwdDataBean.getDwdColumns();
        Map<String, String> payload = dwdDataBean.getPayload();
        Map<String, Object> dwdDataMap = new HashMap<>(dwdColumns);
        dwdDataMap.put(PAYLOAD_KEY, payload);
        if (dwdDataBean.isWiden()) {
            dwdDataMap.put(IS_WIDEN_KEY, "1");
        } else {
            dwdDataMap.put(IS_WIDEN_KEY, "0");
        }

        JSONObject dwdData = JSON.parseObject(JSONObject.toJSONString(dwdDataMap));
//        System.out.println("dwdData -> " + dwdData);
        collector.collect(dwdData);
    }
}
