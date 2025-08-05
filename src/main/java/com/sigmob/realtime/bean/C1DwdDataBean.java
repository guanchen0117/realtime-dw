package com.sigmob.realtime.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-04-12 22:00
 **/
@Data
@NoArgsConstructor
@AllArgsConstructor
public class C1DwdDataBean implements Serializable {

    // 基础维度
    private String source;
    private String ds;
    private String time;
    private String app_id;
    private String platform;
    private String ad_type;
    private String ad_source_channel;
    private String creat_id;
    private String camp_id;
    private String placement_id;
    private String bid_type;
    private String category;
    private String ecpm_target;
    // 算法维度
    private String is_predict;
    private String compute_ctr;
    private String compute_cvr;
    private String predict_ctr;
    private String predict_cvr;
    private String income_is_ocpm;
    private String income_compute_ecpm;
    private String income_ocpm_cpa_price;
    private String dsp_conversion_target;
    private String layer_id;
    private String experiment_id;
    private String algorithm_id;
    private String algorithm_version;
    private String cold_start_state;
    private String experiment_bucket_id;
    private String experiment_bucket_type;
    // 计算指标
    private String vid;
    private String price;
    private Long time_stamp;
    private Long req_timestamp;
    private Long data_flag;

    public C1DwdDataBean(Map<String, String> map) {
        // 基础维度
        this.source = map.getOrDefault("source", "-");
        this.ds = map.getOrDefault("ds", "-");
        this.time = map.getOrDefault("time", "-");
        this.app_id = map.getOrDefault("app_id", "-");
        this.platform = map.getOrDefault("platform", "-");
        this.ad_type = map.getOrDefault("adtype", "-");
        this.ad_source_channel = map.getOrDefault("ad_source_channel", "-");
        this.creat_id = map.getOrDefault("creat_id", "-");
        this.camp_id = map.getOrDefault("camp_id", "-");
        this.placement_id = map.getOrDefault("placement_id", "-");
        this.bid_type = map.getOrDefault("bid_type", "-");
        this.category = map.getOrDefault("category", "-");
        this.ecpm_target = map.getOrDefault("ecpm_target", "-");
        // 算法维度
        this.is_predict = map.getOrDefault("is_predict", "-");
        this.compute_ctr = map.getOrDefault("compute_ctr", "-");
        this.compute_cvr = map.getOrDefault("compute_cvr", "-");
        this.predict_ctr = map.getOrDefault("predict_ctr", "-");
        this.predict_cvr = map.getOrDefault("predict_cvr", "-");
        this.layer_id = map.getOrDefault("layer_id", "-");
        this.experiment_id = map.getOrDefault("experiment_id", "-");
        this.algorithm_id = map.getOrDefault("algorithm_id", "-");
        this.algorithm_version = map.getOrDefault("algorithm_version", "-");
        this.cold_start_state = map.getOrDefault("cold_start_state", "-");
        this.experiment_bucket_id = map.getOrDefault("experiment_bucket_id", "-");
        this.experiment_bucket_type = map.getOrDefault("experiment_bucket_type", "-");

        this.vid = map.getOrDefault("vid", "-");
        this.price = map.getOrDefault("price", "-");
        this.time_stamp = Long.parseLong(map.getOrDefault("time_stamp", "0"));
        this.req_timestamp = Long.parseLong(map.getOrDefault("req_timestamp", "0"));
        this.income_compute_ecpm = map.getOrDefault("compute_ecpm","0");
        this.income_is_ocpm = map.getOrDefault("income_is_ocpm","0");
        this.income_ocpm_cpa_price = map.getOrDefault("ocpm_cpa_price","0");
        this.dsp_conversion_target = map.getOrDefault("conversion_target","0");
    }


//    @Override
//    public String toString() {
//        return source + "\t" + ds + "\t" + time + "\t" + timeStampC1 + "\t" + reqTimeStamp + "\t" + appId + "\t" + platform + "\t" + adType + "\t" + adSourceChannel + "\t" + creatId + "\t" + campId + "\t" + placementId + "\t" + bidType + "\t" + category + "\t" + ecpmTarget + "\t" + isPredict + "\t" + computeCtr + "\t" + computeCvr + "\t" + layerId + "\t" + experimentId + "\t" + algorithmId + "\t" + algorithmVersion + "\t" + coldStartState + "\t" + experimentBucketId + "\t" + experimentBucketType + "\t" + vid  + "\t" + price;
//    }


}
