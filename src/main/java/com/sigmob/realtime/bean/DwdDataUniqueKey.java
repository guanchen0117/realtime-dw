package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 19:11
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DwdDataUniqueKey {
    private String ad_source_channel;
    private String request_id;
    private String vid;
}
