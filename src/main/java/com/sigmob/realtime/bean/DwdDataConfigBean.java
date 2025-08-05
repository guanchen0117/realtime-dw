package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-08-30 10:17
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DwdDataConfigBean {
    private Map<String, String> payload;
    private MetaDataConfigBean metaDataConfigBean;
}
