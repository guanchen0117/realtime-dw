package com.sigmob.realtime.bean;

import com.alibaba.fastjson.JSONObject;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author: guanchen.yang
 * @date: 2023-06-20 15:49
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ApiPriceConfigBean {
    private String payload;
    private JSONObject apiPriceKey;
}
