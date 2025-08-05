package com.sigmob.realtime.func.dws;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import com.alibaba.fastjson.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2025-03-05 14:29
 **/
public class ProcessDws5MapFunc extends RichFlatMapFunction<String, JSONObject> {

    private static final Map<String, String> WHITE_5_DWD_MAP = new HashMap<>();

    private static final List<String> SLD_ARRAY = new ArrayList<>();

    static {
        SLD_ARRAY.add("1");
        SLD_ARRAY.add("2");
        SLD_ARRAY.add("5");
    }

    static {
        WHITE_5_DWD_MAP.put(APP_ID_KEY, "");
        WHITE_5_DWD_MAP.put(PLACEMENT_ID_KEY, "");
        WHITE_5_DWD_MAP.put(SERVER_TIME_KEY, "");
        WHITE_5_DWD_MAP.put(OS_KEY, "");
        WHITE_5_DWD_MAP.put(AD_INFO_CLICK_AREA_KEY, "");
        WHITE_5_DWD_MAP.put(AD_INFO_CLICK_SCENE_KEY, "");
        WHITE_5_DWD_MAP.put(AD_INFO_TEMPLATE_ID_KEY, "");
        WHITE_5_DWD_MAP.put(AD_INFO_ACCPT_IDS_KEY, "");
        WHITE_5_DWD_MAP.put(ANALYSIS_SUB_CATEGORY_KEY, "");
        WHITE_5_DWD_MAP.put(REQUEST_ID_KEY, "");
        WHITE_5_DWD_MAP.put(IS_CPT_CLICK_KEY, "");
        WHITE_5_DWD_MAP.put(SDK_VERSION_KEY, "");
        WHITE_5_DWD_MAP.put(VID_KEY, "");
        WHITE_5_DWD_MAP.put(TIME_STAMP_KEY, "");
        WHITE_5_DWD_MAP.put(AD_SOURCE_CHANNEL_KEY, "");
        WHITE_5_DWD_MAP.put(AD_TYPE_KEY, "");
    }

    @Override
    public void flatMap(String value, Collector<JSONObject> out) throws Exception {
        if (value != null) {
            JSONObject sourceJson = JSONObject.parseObject(value);
            if (sourceJson.getOrDefault(ANALYSIS_SUB_CATEGORY, "-").toString().contains("click")) {
                JSONObject clickSource = new JSONObject();
                for (String dwdKey : WHITE_5_DWD_MAP.keySet()) {
                    if (IS_CPT_CLICK_KEY.equals(dwdKey)) {
                        if (SLD_ARRAY.contains(sourceJson.getOrDefault(AD_INFO_SLD_KEY, "0").toString()) ||
                                sourceJson.getOrDefault(AD_INFO_COORDINATE_KEY, "0").toString().contains("-999")) {
                            clickSource.put(dwdKey, "1");
                        } else {
                            clickSource.put(dwdKey, "0");
                        }
                    } else {
                        clickSource.put(dwdKey, sourceJson.getOrDefault(dwdKey, null));
                    }
                }
                clickSource.put(ANALYSIS_SUB_CATEGORY_KEY, "click");
                out.collect(clickSource);
            }

        }
    }
}
