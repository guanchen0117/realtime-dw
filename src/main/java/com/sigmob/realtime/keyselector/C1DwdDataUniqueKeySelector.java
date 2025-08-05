package com.sigmob.realtime.keyselector;

import com.sigmob.realtime.bean.C1DwdDataBean;
import com.sigmob.realtime.bean.C1DwdDataUniqueKey;
import org.apache.flink.api.java.functions.KeySelector;

/**
 * @author: guanchen.yang
 * @date: 2022-04-14 15:39
 **/
public class C1DwdDataUniqueKeySelector implements KeySelector<C1DwdDataBean, C1DwdDataUniqueKey> {
    @Override
    public C1DwdDataUniqueKey getKey(C1DwdDataBean c1DwdDataBean) throws Exception {
        return new C1DwdDataUniqueKey(c1DwdDataBean.getAd_source_channel(), c1DwdDataBean.getVid());
    }
}
