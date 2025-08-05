package com.sigmob.realtime.process;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdMetaData;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.CATEGORY_KEY;
import static com.sigmob.realtime.process.ProcessCommon.filterPayloadValue;
import static com.sigmob.realtime.process.ProcessWidenCommon.*;


/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:10
 **/
public class ProcessETL5 {

    public static DwdDataBean process5DataLog(Map<String, String> rawData,
                                              Map<String, List<DwdMetaData>> dwdMetaDataMap) {
        HashMap<String, String> dwdColumns = new HashMap<>();
        HashMap<String, String> payloadColumns = new HashMap<>();
        Map<String, String> widenColumns = new HashMap<>();
        for (String widenCode : dwdMetaDataMap.keySet()) {
            List<DwdMetaData> dwdMetaDataList = dwdMetaDataMap.get(widenCode);
            DwdDataBean dwdDataBean = processWidenCode10000(widenCode, rawData, dwdMetaDataList, true);
            dwdColumns.putAll(dwdDataBean.getDwdColumns());
            widenColumns.putAll(dwdDataBean.getWidenColumns());
//            payloadColumns.putAll(dwdDataBean.getPayload());
        }
        return new DwdDataBean(payloadColumns, dwdColumns, widenColumns, System.currentTimeMillis(), true);
    }
}
