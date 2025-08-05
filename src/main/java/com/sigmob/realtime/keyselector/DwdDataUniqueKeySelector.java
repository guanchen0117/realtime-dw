package com.sigmob.realtime.keyselector;

import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import org.apache.flink.api.java.functions.KeySelector;

import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:06
 **/
public class DwdDataUniqueKeySelector implements KeySelector<DwdDataConfigBean, DwdDataUniqueKey> {

    @Override
    public DwdDataUniqueKey getKey(DwdDataConfigBean dwdDataConfigBean) throws Exception {
        Map<String, String> payload = dwdDataConfigBean.getPayload();
        return new DwdDataUniqueKey(payload.get(AD_SOURCE_CHANNEL_KEY), payload.get(REQUEST_ID_KEY), payload.get(VID_KEY));
    }
}
