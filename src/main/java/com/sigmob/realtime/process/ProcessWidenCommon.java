package com.sigmob.realtime.process;

import com.google.common.base.Joiner;
import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.utils.StringUtilsPlus;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.hadoop.yarn.webapp.hamlet.Hamlet;
import redis.clients.jedis.Jedis;

import java.util.*;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.constant.CommonConstant.AD_SOURCE_CHANNEL_KEY;
import static com.sigmob.realtime.constant.DDL_Constant.ADD_COLUMNS;
import static com.sigmob.realtime.constant.DDL_Constant.ALTER_ADD_COLUMNS;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-24 19:27
 **/
public class ProcessWidenCommon {
    /**
     * 生成需要添加的字段列
     *
     * @param dwdMetaDataList
     * @return
     */
    public static List<String> alterAddColumns(List<DwdMetaData> dwdMetaDataList) {
        List<String> columnValues = new ArrayList<>();
        dwdMetaDataList.forEach(dwdMetaData -> columnValues.add(
                String.format(ADD_COLUMNS, dwdMetaData.getDwdColumn()
                        , dwdMetaData.getDataType()
                        , dwdMetaData.getColumnMeaning())));
        return columnValues;
    }

    /**
     * 处理展开的逻辑
     *
     * @param rawData         原始数据
     * @param dwdMetaDataList 字段元数据信息
     * @return
     */
    public static DwdDataBean processWidenCode10000(String widenCode, Map<String, String> rawData,
                                                    List<DwdMetaData> dwdMetaDataList,
                                                    boolean isWiden) {
        Map<String, String> dwdDataMap = new HashMap<>();
        Map<String, String> dwdPayloadDataMap = new HashMap<>();
        Map<String, String> widenDataMap = new HashMap<>();
        dwdMetaDataList.forEach(dwdMetaData -> {
            String columnKey = dwdMetaData.getOriginalColumn();
            // TODO ?
            dwdDataMap.put(dwdMetaData.getDwdColumn(), rawData.getOrDefault(columnKey, null));
            if (!WIDEN_CODE_10000.equals(widenCode)) {
                widenDataMap.put(dwdMetaData.getDwdColumn(), rawData.getOrDefault(columnKey, null));
            }
        });
        return new DwdDataBean(dwdPayloadDataMap, dwdDataMap, widenDataMap, null, isWiden);
    }

    public static DwdDataBean processWidenCodeCommon(Map<String, String> rawData,
                                                     List<DwdMetaData> dwdMetaDataList,
                                                     boolean isWiden) {
        Map<String, String> dwdDataMap = new HashMap<>();
        Map<String, String> dwdPayloadDataMap = new HashMap<>();
        Map<String, String> widenDataMap = new HashMap<>();
        dwdMetaDataList.forEach(dwdMetaData -> {
            String columnKey = dwdMetaData.getOriginalColumn();
            // TODO ?
            dwdDataMap.put(dwdMetaData.getDwdColumn(), rawData.getOrDefault(columnKey, null));
        });
        return new DwdDataBean(dwdPayloadDataMap, dwdDataMap, widenDataMap, null, isWiden);
    }

    /**
     * 处理10002 35-3号点的处理逻辑 只打宽出价的逻辑
     *
     * @param rawData
     * @param dwdMetaDataList
     * @return
     */
    public static DwdDataBean processWidenCodeToRedis(String widenCode, Map<String, String> rawData,
                                                      List<DwdMetaData> dwdMetaDataList,
                                                      Jedis jedis,
                                                      String redisKey,
                                                      int expireTime) throws Exception {

        // 展开
        DwdDataBean dwdDataBean = processWidenCode10000(widenCode, rawData, dwdMetaDataList, true);
        Map<String, String> dwdDataMap = new HashMap<>(dwdDataBean.getDwdColumns());
        Map<String, String> dwdPayloadMap = new HashMap<>();
        Map<String, String> widenDataMap = new HashMap<>(dwdDataBean.getWidenColumns());

//        jedis.setex(redisKey.getBytes(), expireTime, mapToBytes(widenDataMap));
        return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenDataMap, null, true);
    }


    /**
     * 处理35号点打宽的底层逻辑
     *
     * @param dwdDataBean
     * @param params
     * @param jedis
     * @return
     * @throws Exception
     */
    public static DwdDataBean processResponseCommon(DwdDataBean dwdDataBean, ParameterTool params, Jedis jedis) throws Exception {
        Map<String, String> dwdColumns = dwdDataBean.getDwdColumns();
        Map<String, String> widenColumns = dwdDataBean.getWidenColumns() == null ? new HashMap<>() : dwdDataBean.getWidenColumns();
        String redisKey35 = getRedisKey(dwdColumns, params.get(DWD_WIDEN_LOG_HB_35_10002_REDIS_KEY));
        String redisKey3 = getRedisKey(dwdColumns, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
        // 3号点竞价模式下才做计算 先将35号点的数据打宽
        int expireTime = params.getInt(DWD_WIDEN_RESPONSE_EXPIRE_TIME);
        if (!StringUtilsPlus.isBlank(dwdColumns.getOrDefault(HB_ID_KEY, null))) {
            if (jedis.exists(redisKey35.getBytes())) {
                // 读取35号点的数据
                Map<String, String> widenMap = bytesToMap(jedis.get(redisKey35.getBytes()));
                if (widenMap != null) {
                    dwdColumns.putAll(widenMap);
                    widenColumns.putAll(widenMap);
                }
                // 更新3号点的缓存数据
                jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
                dwdDataBean.setDwdColumns(dwdColumns);
                dwdDataBean.setWiden(true);
            } else {
                dwdDataBean.setWiden(false);
            }
        } else {
            dwdDataBean.setWiden(true);
        }
        return dwdDataBean;
    }

    /**
     * 将redis中的HB相关的字段对三号点打宽, payload去除
     *
     * @param dwdDataMap
     * @param jedis
     * @param redisKey
     * @return
     */
    public static DwdDataBean processWidenCodeFromRedis(Map<String, String> dwdDataMap,
                                                        Map<String, String> widenDataMap,
                                                        List<DwdMetaData> dwdMetaDataList,
                                                        Jedis jedis,
                                                        String redisKey, String widenCode) throws Exception {
        Map<String, String> dwdPayloadMap = new HashMap<>();

        if (jedis.exists(redisKey.getBytes())) {
            Map<String, String> widenMap = bytesToMap(jedis.get(redisKey.getBytes())) == null ? new HashMap<>() : bytesToMap(jedis.get(redisKey.getBytes()));
            if (widenMap != null) {
                if (!WIDEN_CODE_10005.equals(widenCode)) {
                    widenDataMap.putAll(widenMap);
                }
                dwdDataMap.putAll(widenMap);
            }
            return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenDataMap, null, true);
        } else {
            return new DwdDataBean(dwdPayloadMap, dwdDataMap, widenDataMap, System.currentTimeMillis(), false);
        }

    }

    /**
     * 生成修改字段的DDL
     *
     * @param tableName
     * @param updateDwdMap
     * @return
     */
    public static String processAlterColumns(String tableName, Map<String, List<DwdMetaData>> updateDwdMap) {
        List<DwdMetaData> updateDwdMetaData = new ArrayList<>();
        // 更新报表的数据 DDL
        updateDwdMap.forEach((widenCodeName, updateDwdMetaDataList) -> updateDwdMetaData.addAll(updateDwdMetaDataList));
        return String.format(ALTER_ADD_COLUMNS, tableName, Joiner.on(",").join(alterAddColumns(updateDwdMetaData)));
    }

    public static String getRedisKey(Map<String, String> rawData, String redisKey) {
        return String.format(redisKey, rawData.get(REQUEST_ID_KEY), rawData.containsKey(VID_KEY) ? rawData.get(VID_KEY) : rawData.get(REQUEST_ID_KEY), redisKey.contains(NUMBER_POINT_35) ? null : rawData.get(AD_SOURCE_CHANNEL_KEY));
    }

    public static int getStartExpireTime(Map<String, String> dwdDataColumn, ParameterTool params) {
        String adSourceChannel = dwdDataColumn.getOrDefault(AD_SOURCE_CHANNEL_KEY, "0");
        String incomeBidType = dwdDataColumn.getOrDefault(INCOME_BID_TYPE_KEY, "0");
        return "1000".equals(adSourceChannel) && "3".equals(incomeBidType)
                ? params.getInt(DWD_WIDEN_SIGMOB_START_EXPIRE_TIME) : params.getInt(DWD_WIDEN_START_EXPIRE_TIME);
    }
}
