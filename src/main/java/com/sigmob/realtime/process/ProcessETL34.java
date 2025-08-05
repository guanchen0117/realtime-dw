package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;


/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:10
 **/
public class ProcessETL34 {

    public static DwdDataBean process34DataLog(Map<String, String> rawData,
                                               Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                               RedisAsyncCommands<String, byte[]> async, ParameterTool params) throws Exception {

        Map<String, String> dwd34Map = new HashMap<>();
        Map<String, String> dwdPayloadMap = new HashMap<>();
        Map<String, String> widenMap = new HashMap<>();

        dwdMetaDataMap.forEach((widenCode, metaDataList) -> {
            DwdDataBean spreadDwdDataBean = processWidenCode10000(widenCode, rawData, metaDataList, true);
            dwd34Map.putAll(spreadDwdDataBean.getDwdColumns());
            widenMap.putAll(spreadDwdDataBean.getWidenColumns());
        });

        String redisKey = getRedisKey(dwd34Map, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
//        if (dwd34Map.containsKey(HB_ID_KEY) && dwd34Map.get(HB_ID_KEY) != null) {
        if ("1".equals(params.get(OPERATION_CONTROL_34_SWITCH))) {
            return new DwdDataBean(dwdPayloadMap, dwd34Map, widenMap, null, true);
        } else {
//            if (!dwd34Map.containsKey(HB_ID_KEY) || dwd34Map.get(HB_ID_KEY) == null) {
//                return new DwdDataBean(dwdPayloadMap, dwd34Map, widenMap, null, true);
//            } else {
            if (async.exists(redisKey).get(50, TimeUnit.MILLISECONDS) == 1) {
                Map<String, String> widen3Map = bytesToMap(async.get(redisKey).get(30, TimeUnit.MILLISECONDS)) == null ? null : bytesToMap(async.get(redisKey).get(30, TimeUnit.MILLISECONDS));
                if (widen3Map != null) {
                    dwd34Map.put(UNIQUE_ID_KEY, widen3Map.getOrDefault(UNIQUE_ID_KEY, "0"));
                    dwd34Map.put(API_PLACEMENT_ID, widen3Map.getOrDefault(API_PLACEMENT_ID, "-"));
                    dwd34Map.put(DSP_TASK_ID, widen3Map.getOrDefault(DSP_TASK_ID, "-"));
                }
                return new DwdDataBean(dwdPayloadMap, dwd34Map, widenMap, null, true);
            }
            return new DwdDataBean(dwdPayloadMap, dwd34Map, widenMap, System.currentTimeMillis(), true);
//            }
        }

//        } else {
//            return new DwdDataBean(dwdPayloadMap, dwd34Map, widenMap, null, true);
//        }

    }

    /**
     * 34号点数据核心处理逻辑
     *
     * @param dwdMetaDataMap
     * @param rawData
     * @param dwd34Map10000
     * @param widenMap
     */
    public static void process34DataLogCommon(Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                              Map<String, String> rawData,
                                              Map<String, String> dwd34Map10000,
                                              Map<String, String> widenMap) {
        for (String widenCode : dwdMetaDataMap.keySet()) {
            List<DwdMetaData> dwdMetaDataList = dwdMetaDataMap.get(widenCode);
            // 34打宽3号点, 暂时先全部展开, 实时的数据暂不打宽
            DwdDataBean dwdDataBean = processWidenCode10000(widenCode, rawData, dwdMetaDataList, true);
            // 只是展开操作 将数据展开 落地
            dwd34Map10000.putAll(dwdDataBean.getDwdColumns());
            widenMap.putAll(dwdDataBean.getWidenColumns());
        }
    }


}
