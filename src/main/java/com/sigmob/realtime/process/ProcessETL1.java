package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;


import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.processWidenCode10000;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-25 17:37
 **/
public class ProcessETL1 {

    public static DwdDataBean process1DataLog(Map<String, String> rawData,
                                              Map<String, List<DwdMetaData>> dwdMetaDataMap,
                                              Jedis jedis,
                                              ParameterTool params) throws Exception {

        // 1、将数据合并 2、将数据打宽存至redis,数据有效期保留一天
        List<DwdMetaData> dwdMetaDataList = dwdMetaDataMap.get(WIDEN_CODE_10005);

        return processWidenCode10000(WIDEN_CODE_10005, rawData, dwdMetaDataList, true);
//        jedis.setex(String.format(params.get(DWD_WIDEN_LOG_DEVICE_1_10005_REDIS_KEY), rawData.get(DEVICE_ID_KEY)).getBytes(),
//                params.getInt(DWD_WIDEN_REDIS_EXPIRE_TIME_1_10005),
//                mapToBytes(dwdDataBean.getWidenColumns()));
    }
}
