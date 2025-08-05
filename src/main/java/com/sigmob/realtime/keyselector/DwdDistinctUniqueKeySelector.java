package com.sigmob.realtime.keyselector;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import org.apache.flink.api.java.functions.KeySelector;

import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:06
 **/
public class DwdDistinctUniqueKeySelector implements KeySelector<JSONObject, DwdDataUniqueKey> {

    @Override
    public DwdDataUniqueKey getKey(JSONObject sourceJson) throws Exception {
        return new DwdDataUniqueKey(sourceJson.getString(AD_SOURCE_CHANNEL_KEY), sourceJson.getString(REQUEST_ID_KEY), sourceJson.getString(VID_KEY));
    }
}
