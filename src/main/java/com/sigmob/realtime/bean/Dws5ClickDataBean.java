package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import com.alibaba.fastjson.JSONObject;

import java.io.Serializable;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2025-03-05 17:54
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Dws5ClickDataBean implements Serializable {
    private Map<String, String> clickJson;
}
