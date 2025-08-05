package com.sigmob.realtime.keyselector;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import com.sigmob.realtime.bean.DwsClick5DataUniqueKey;
import org.apache.flink.api.java.functions.KeySelector;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:06
 **/
public class DwsCick5UniqueKeySelector implements KeySelector<JSONObject, DwsClick5DataUniqueKey> {

    @Override
    public DwsClick5DataUniqueKey getKey(JSONObject sourceJson) throws Exception {
        return new DwsClick5DataUniqueKey(sourceJson.getString(AD_SOURCE_CHANNEL_KEY),
                sourceJson.getString(REQUEST_ID_KEY),
                sourceJson.getString(VID_KEY),
                sourceJson.getString(AD_INFO_CLICK_AREA_KEY),
                sourceJson.getString(AD_INFO_CLICK_SCENE_KEY)
        );
    }
}
