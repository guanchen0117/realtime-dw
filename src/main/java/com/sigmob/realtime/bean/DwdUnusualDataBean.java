package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-10-28 09:39
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DwdUnusualDataBean {
    public DwdDataBean dwdDataBean;
    public Map<String, List<DwdMetaData>> dwdMetaDataMap;
}
