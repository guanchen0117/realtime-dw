package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 21:10
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class MetaDataConfigBean {
    private Map<String, List<DwdMetaData>> metaDataConfig;
}
