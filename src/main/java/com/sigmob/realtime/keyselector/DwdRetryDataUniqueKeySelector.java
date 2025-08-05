package com.sigmob.realtime.keyselector;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import com.sigmob.realtime.bean.DwdUnusualDataBean;
import org.apache.flink.api.java.functions.KeySelector;

import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-30 17:28
 **/
public class DwdRetryDataUniqueKeySelector implements KeySelector<DwdDataBean, DwdDataUniqueKey> {
    @Override
    public DwdDataUniqueKey getKey(DwdDataBean dwdDataBean) throws Exception {
        Map<String, String> dwdColumns = dwdDataBean.getDwdColumns();
        return new DwdDataUniqueKey(dwdColumns.get(AD_SOURCE_CHANNEL_KEY), dwdColumns.get(REQUEST_ID_KEY), dwdColumns.get(VID_KEY));

    }
}
