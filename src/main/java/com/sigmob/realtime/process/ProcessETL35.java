package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessCommon.filterPayloadValue;
import static com.sigmob.realtime.process.ProcessWidenCommon.*;


/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:10
 **/
public class ProcessETL35 {
    public static DwdDataBean process35DataLog(Map<String, String> rawData,
                                               Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                               Jedis jedis,
                                               ParameterTool params) throws Exception {
        Map<String, String> dwd35Map = new HashMap<>();
        Map<String, String> dwdPayloadMap = new HashMap<>();
        Map<String, String> widenMap = new HashMap<>();

        process35DataLogCommon(dwdMetaDataMap, rawData, dwd35Map, widenMap, jedis, params);

        return new DwdDataBean(dwdPayloadMap, dwd35Map, widenMap, System.currentTimeMillis(), true);
    }

    /**
     * 处理35号点的公共方法
     *
     * @param dwdMetaDataMap
     * @param rawData
     * @param dwdDataMap
     * @param widenMap
     * @param jedis
     * @param params
     * @throws Exception
     */
    public static void process35DataLogCommon(Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                              Map<String, String> rawData,
                                              Map<String, String> dwdDataMap,
                                              Map<String, String> widenMap,
                                              Jedis jedis,
                                              ParameterTool params) throws Exception {
        dwdMetaDataMap.forEach((widenCode, dwdMetaDataList) -> {
            DwdDataBean dwdDataBean = processWidenCode10000(widenCode, rawData, dwdMetaDataList, true);
            // 只是展开操作 将数据展开 落地
            dwdDataMap.putAll(dwdDataBean.getDwdColumns());
        });
        // 去除需要打宽的key
        // 35打宽3号点, 将HB出价信息的数据落到redis
        if (rawData.containsKey(HB_ID_KEY)) {
            String hbRedisKey35_10002 = getRedisKey(rawData, params.get(DWD_WIDEN_LOG_HB_35_10002_REDIS_KEY));
            int expireTime = params.getInt(DWD_WIDEN_REDIS_EXPIRE_TIME_35_10002);
            DwdDataBean dwdDataBean10002 = processWidenCodeToRedis(WIDEN_CODE_10002, rawData, dwdMetaDataMap.get(WIDEN_CODE_10002), jedis, hbRedisKey35_10002, expireTime);
            widenMap.putAll(dwdDataBean10002.getWidenColumns());
        }
    }
}

