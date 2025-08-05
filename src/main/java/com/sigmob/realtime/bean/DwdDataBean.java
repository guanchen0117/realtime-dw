package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-08-24 13:42
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DwdDataBean implements Serializable {
    public Map<String, String> payload;
    public Map<String, String> dwdColumns;
    public Map<String, String> widenColumns;
    // 标识数据收集时间
    public Long processTime;
    public boolean isWiden;
}
