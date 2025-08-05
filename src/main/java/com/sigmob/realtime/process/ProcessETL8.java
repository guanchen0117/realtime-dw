package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.utils.StringUtilsPlus;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.processWidenCodeFromRedis;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:09
 **/
public class ProcessETL8 {

    public static DwdDataBean process8DataLog(Map<String, String> rawData,
                                              Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                              Jedis jedis,
                                              ParameterTool params) throws Exception {

        return process8DataLogCommon(dwdMetaDataMap, rawData, jedis, params);

    }

    /**
     * 打宽8号点的数据
     *
     * @param dwdMetaDataMap 元数据配置信息
     * @param rawData        原始数据
     * @param jedis          redis链接
     */
    public static DwdDataBean process8DataLogCommon(Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                                    Map<String, String> rawData,
                                                    Jedis jedis, ParameterTool params) throws Exception {
        rawData.put(CATEGORY_KEY, rawData.get(EVENT_KEY));
        HashMap<String, String> dwdPayloadMap = new HashMap<>();
        Map<String, String> dwdDataMap = new HashMap<>();
        Map<String, String> widenMap = new HashMap<>();
        // 将8号点的字段展开
        dwdMetaDataMap.forEach((widenCode, metaDataList) -> {
            DwdDataBean spreadDwdDataBean = processWidenCode10000(widenCode, rawData, metaDataList, true);
            dwdDataMap.putAll(spreadDwdDataBean.getDwdColumns());
            widenMap.putAll(spreadDwdDataBean.getWidenColumns());
        });

        String redisStartKey = getRedisKey(dwdDataMap, params.get(DWD_WIDEN_LOG_START_8_10003_REDIS_KEY));
        String redisResponseKey = getRedisKey(dwdDataMap, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
        if ("1".equals(params.get(OPERATION_CONTROL_ELSE_SWITCH))) {
            return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenMap, null, true);
        } else {
            // 子广告直接下发
            if (ANALYSIS_CLOSE_CARD_VALUE.equals(dwdDataMap.get(ANALYSIS_CLOSE_CARD_KEY))) {
                return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenMap, null, true);
            } else {
                if (ACTIVE_EVENT.equals(rawData.get(EVENT_KEY))) {
                    DwdDataBean dwdDataBeanActive = processWidenCodeFromRedis(dwdDataMap, widenMap, dwdMetaDataMap.get(WIDEN_CODE_10003), jedis, redisStartKey, WIDEN_CODE_10003);
                    dwdDataMap.putAll(dwdDataBeanActive.getDwdColumns());
                    widenMap.putAll(dwdDataBeanActive.getWidenColumns());
                    return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenMap, null, true);
                } else {
                    // 非激活事件跟3号点打宽
                    DwdDataBean dwdDataBean10003 = processWidenCodeFromRedis(dwdDataMap, widenMap, dwdMetaDataMap.get(WIDEN_CODE_10003), jedis, redisResponseKey, WIDEN_CODE_10003);
                    dwdDataMap.put(CATEGORY_KEY, rawData.get(EVENT_KEY));
                    // 打宽则下发 否则回流
                    if (dwdDataBean10003.isWiden()) {
                        dwdDataMap.putAll(dwdDataBean10003.getDwdColumns());
                        widenMap.putAll(dwdDataBean10003.getWidenColumns());
                        // 存入曝光的缓存 直投CPA存储5天/其他存储30Min
                        if (START_EVENT.equals(rawData.get(EVENT_KEY))) {
                            int expireTime = getStartExpireTime(dwdDataMap, params);
                            jedis.setex(redisStartKey.getBytes(), expireTime, mapToBytes(widenMap));
//                    processWidenCodeToRedis(WIDEN_CODE_10003, dwdDataMap, dwdMetaDataMap.get(WIDEN_CODE_10003), jedis, redisStartKey, expireTime);
                        }
                        return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenMap, null, true);
                    } else {
                        return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenMap, System.currentTimeMillis(), false);
                    }
                }
            }
        }
    }
}

