package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.hadoop.util.hash.Hash;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.ScanResult;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessCommon.filterPayloadValue;
import static com.sigmob.realtime.process.ProcessWidenCommon.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:09
 **/
public class ProcessETL3 {


    public static void process3RequestDataLog(Map<String, String> rawData,
                                              Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                              DwdDataBean dwdDataBean
                                              ) throws Exception {
//        if ("0".equals(rawData.get(RESPONSE_KEY))) {
        rawData.put(CATEGORY_KEY, CATEGORY_REQUEST_VALUE);
        rawData.put(REQUEST_TIME_KEY, rawData.get(SERVER_TIME_KEY));

        // 处理请求
        Map<String, String> dwd3Map = new HashMap<>();
        Map<String, String> dwdPayloadMap = new HashMap<>();
        Map<String, String> widenMap = new HashMap<>();
        dwdMetaDataMap.forEach((widenCode, dwdMetaDataList) -> {
            DwdDataBean dwdDataBeanRequest = processWidenCodeCommon(rawData, dwdMetaDataList, true);
            // 只是展开操作 将数据展开 落地
            dwd3Map.putAll(dwdDataBeanRequest.getDwdColumns());
            // 去除需要打宽的key
//                dwdPayloadMap.putAll(dwdDataBeanRequest.getPayload());
        });
        // 打宽开关
//        if ("0".equals(params.get(OPERATION_CONTROL_SWITCH))) {
//            // 打宽设备ID信息
//            if (dwdMetaDataMap.containsKey(WIDEN_CODE_10005)) {
//                String deviceRedisKey = String.format(params.get(DWD_WIDEN_LOG_DEVICE_1_10005_REDIS_KEY), rawData.get(DEVICE_ID_KEY));
//                DwdDataBean dwdDataBean10005 = processWidenCodeFromRedis(rawData, widenMap, dwdMetaDataMap.get(WIDEN_CODE_10005), jedis, deviceRedisKey, WIDEN_CODE_10005);
//                Map<String, String> dwdWidenColumn10005 = dwdDataBean10005.getDwdColumns();
//                dwd3Map.putAll(dwdWidenColumn10005);
//            }
//        }
        dwdDataBean.setDwdColumns(dwd3Map);
        dwdDataBean.setWiden(true);
        dwdDataBean.setPayload(dwdPayloadMap);


    }

    public static DwdDataBean process3ResponseDataLog(Map<String, String> rawData,
                                                      Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                                      Jedis jedis,
                                                      ParameterTool params) throws Exception {

        // 1、展开  2.1、先跟35号点进行数据打宽 2.2、redis中存的是需要打宽的所有的字段 3、设备信息打宽 4、维表信息打宽（supply、直投） 5、请求数据单独处理 6、返回数据单独处理
        Map<String, String> dwdPayloadMap = new HashMap<>();
        DwdDataBean dwdDataBean = process3DataLogCommon(dwdMetaDataMap, rawData, dwdPayloadMap, jedis, params);
//        dwdDataBean.setDwdColumns(dwd3Map);
        // 过滤长度大于200的
//        filterPayloadValue(dwdPayloadMap, dwdMetaDataMap);
        dwdDataBean.setPayload(dwdPayloadMap);
        if (CATEGORY_REQUEST_VALUE.equals(rawData.get(CATEGORY_KEY))) dwdDataBean.setWiden(true);
        dwdDataBean.setProcessTime(System.currentTimeMillis());
        return dwdDataBean;
    }


    /**
     * 处理3号点的数据
     *
     * @param dwdMetaDataMap
     * @param rawData
     * @param dwdPayloadMap
     * @param jedis
     * @throws Exception
     */
    public static DwdDataBean process3DataLogCommon(Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                                    Map<String, String> rawData,
                                                    Map<String, String> dwdPayloadMap,
                                                    Jedis jedis, ParameterTool params) throws Exception {
        // 先将category进行更新
        DwdDataBean dwdDataBean = null;
        rawData.put(CATEGORY_KEY, CATEGORY_RESPONSE_VALUE);
        rawData.put(REQUEST_TIME_KEY, rawData.get(SERVER_TIME_KEY));
        Map<String, String> dwdDataMap = new HashMap<>();
        Map<String, String> widenColumns = new HashMap<>();
        // 处理返回
        if (CATEGORY_RESPONSE_VALUE.equals(rawData.get(CATEGORY_KEY))) {
            // 将所有字段数据展开 将需要打宽的字段单独放到Map中
            dwdMetaDataMap.forEach((widenCode, metaDataList) -> {
                DwdDataBean spreadDataBean = processWidenCode10000(widenCode, rawData, metaDataList, true);
                dwdDataMap.putAll(spreadDataBean.getDwdColumns());
                widenColumns.putAll(spreadDataBean.getWidenColumns());
            });
            String deviceRedisKey = String.format(params.get(DWD_WIDEN_LOG_DEVICE_1_10005_REDIS_KEY), rawData.get(DEVICE_ID_KEY));
            String hbRedisKey35_10002 = getRedisKey(rawData, params.get(DWD_WIDEN_LOG_HB_35_10002_REDIS_KEY));
            String redisKey3 = getRedisKey(dwdDataMap, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
            int expireTime = params.getInt(DWD_WIDEN_RESPONSE_EXPIRE_TIME);
            // 保留有效返回数据打点
            if ("0".equals(params.get(OPERATION_CONTROL_SWITCH)) && "0".equals(dwdDataMap.getOrDefault(REASON_CODE_KEY, "1"))) {
                jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
            }
            dwdDataBean = new DwdDataBean(dwdPayloadMap, dwdDataMap, widenColumns, null, true);

//            else {
//
//                // 设备信息数据打宽
////                if (jedis.exists(deviceRedisKey)) {
////                    DwdDataBean dwdDataBean10005 = processWidenCodeFromRedis(rawData, widenColumns, dwdMetaDataMap.get(WIDEN_CODE_10005), jedis, deviceRedisKey, WIDEN_CODE_10005);
////                    Map<String, String> dwdColumn10005 = dwdDataBean10005.getDwdColumns();
////                    Map<String, String> widenColumn10005 = dwdDataBean10005.getWidenColumns();
////                    dwdDataMap.putAll(dwdColumn10005);
////                    widenColumns.putAll(widenColumn10005);
////                }
////                // 打宽35号点
////                if (rawData.containsKey(HB_ID_KEY)) {
////                    if (jedis.exists(hbRedisKey35_10002.getBytes())) {
////                        DwdDataBean dwdDataBean10002 = processWidenCodeFromRedis(rawData, widenColumns, dwdMetaDataMap.get(WIDEN_CODE_10002_AND_10003), jedis, hbRedisKey35_10002, WIDEN_CODE_10002_AND_10003);
////                        Map<String, String> dwdWidenColumns = dwdDataBean10002.getDwdColumns();
////                        Map<String, String> widenColumn10002 = dwdDataBean10002.getWidenColumns();
////                        dwdDataMap.putAll(dwdWidenColumns);
////                        widenColumns.putAll(widenColumn10002);
////                        // 将打宽之后的返回数据存入redis中
////                        jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
////                        dwdDataBean = new DwdDataBean(dwdPayloadMap, dwdDataMap, widenColumns, null, true);
////                    } else {
////                        dwdDataBean = new DwdDataBean(dwdPayloadMap, dwdDataMap, widenColumns, System.currentTimeMillis(), false);
////                    }
////                } else {
////                    // 如果不包含hb_id 直接下发
////                    jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
////                    dwdDataBean = new DwdDataBean(dwdPayloadMap, dwdDataMap, widenColumns, null, true);
////                }
//            }
        }
        return dwdDataBean;

    }
}
