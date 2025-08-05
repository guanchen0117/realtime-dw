package com.sigmob.realtime.keyselector;

import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import com.sigmob.realtime.bean.DwdUniqueId;
import org.apache.flink.api.java.functions.KeySelector;

import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:06
 **/
public class DwdUniqueIdSelector implements KeySelector<Map<String, String>, DwdUniqueId> {

    @Override
    public DwdUniqueId getKey(Map<String, String> payload) throws Exception {
        return new DwdUniqueId(payload.getOrDefault(UID_KEY,"-"));
    }
}
