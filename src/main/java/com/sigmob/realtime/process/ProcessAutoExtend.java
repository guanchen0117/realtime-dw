package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.HiveUtils;
import com.sigmob.realtime.utils.SkyBookUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;

import java.util.*;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.conf.DwdPropertiesConfig.DWD_NUMBER_POINT_ALTER_COLUMN_REDIS_KEY_EXPIRE_TIME;
import static com.sigmob.realtime.process.ProcessWidenCommon.processAlterColumns;

/**
 * @author: guanchen.yang
 * @date: 2022-08-26 16:19
 **/
@Slf4j
public class ProcessAutoExtend {

    /**
     * 各点号修改列的公共方法
     *
     * @param jedis
     * @param updateDwdMap
     * @param numberPoint
     * @param params
     */
    public static void updateColumnsCommon(Jedis jedis, Map<String, List<DwdMetaData>> updateDwdMap, String numberPoint, ParameterTool params) {
        // 所有需要更新的元数据信息合并
        ArrayList<DwdMetaData> allDwdMetaDataList = new ArrayList<>();
        updateDwdMap.forEach((widenCode, dwdMetaData) -> allDwdMetaDataList.addAll(dwdMetaData));
        String alterColumnsT0DDL = processAlterColumns(String.format(params.get(DWD_T0_TABLE_NAME), numberPoint), updateDwdMap);
        String alterColumnsT1DDL = processAlterColumns(String.format(params.get(DWD_T1_TABLE_NAME), numberPoint), updateDwdMap);

        // 更新列
        ProcessAutoExtend.updateColumns(jedis,
                String.format(params.get(DWD_NUMBER_POINT_COLUMN_REDIS_KEY), numberPoint),
                String.format(params.get(DWD_NUMBER_POINT_ALTER_COLUMN_REDIS_KEY), numberPoint),
                Integer.parseInt(params.get(DWD_NUMBER_POINT_ALTER_COLUMN_REDIS_KEY_EXPIRE_TIME)),
                alterColumnsT1DDL,
                alterColumnsT0DDL,
                allDwdMetaDataList,
                params);
    }


    /**
     * 自动更新列
     * TODO 1、先与redis进行交互 拿到全局锁 2、更新列  3、更新元数据信息 4、释放锁
     *
     * @param jedis
     * @param tableColumnsKey
     * @param alterColumnKey
     * @param alterColumnExpireTime
     * @param alterT1ColumnsDDL
     * @param alterT0ColumnsDDL
     * @param dwdMetaDataList
     * @param params
     */
    public static void updateColumns(Jedis jedis,
                                     String tableColumnsKey,
                                     String alterColumnKey,
                                     int alterColumnExpireTime,
                                     String alterT1ColumnsDDL,
                                     String alterT0ColumnsDDL,
                                     List<DwdMetaData> dwdMetaDataList,
                                     ParameterTool params) {
        Set<String> addColumns = new HashSet<>();
        // 从redis中获取已经存在的列
        Set<String> tableColumns = jedis.smembers(tableColumnsKey);
        // 获取需要添加的列
        dwdMetaDataList.forEach(dwdMetaData -> {
            if (!tableColumns.contains(dwdMetaData.getDwdColumn()))
                addColumns.add(dwdMetaData.getDwdColumn());
        });
        // 需要添加 加redis全局锁, 修改列操作，释放锁
        if (addColumns.size() > 0) {
            // 更新redis中表结构信息
            addColumns.forEach(column -> jedis.sadd(tableColumnsKey, column));
            // 判断是否有线程正在修改，如果有就等待，如果没有就让该线程拿到锁进行修改
            if (!jedis.exists(alterColumnKey)) {
                jedis.setex(alterColumnKey, alterColumnExpireTime, "1");
                alterTableColumns(alterT0ColumnsDDL, params);
                alterTableColumns(alterT1ColumnsDDL, params);
            }
        }
    }

    /**
     * 修改列
     *
     * @param alterColumnsDDL
     * @param params
     */
    public static void alterTableColumns(String alterColumnsDDL, ParameterTool params) {
        // 修改T+0表, 修改T+1表
        try {
            HiveUtils.alterTable(alterColumnsDDL);
        } catch (Exception e) {
            try {
                HiveUtils.alterTable(alterColumnsDDL);
            } catch (Exception ex) {
                try {
                    HiveUtils.alterTable(alterColumnsDDL);
                } catch (Exception exc) {
                    exc.printStackTrace();
                    SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(),
                            "Failed to modify the columns -> " + e.getMessage());
                }
            }
        }
    }


}
