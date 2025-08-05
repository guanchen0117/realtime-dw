package com.sigmob.realtime.utils;

import com.sigmob.realtime.bean.C1DwdDataBean;

/**
 * @author: guanchen.yang
 * @date: 2022-06-08 19:33
 **/
public class MergeUtils {
    /**
     * 合并数据
     *
     * @param currentData 当前的数据
     * @param stateData   状态数据
     * @return
     */
    public static C1DwdDataBean mergeColumns(C1DwdDataBean currentData, C1DwdDataBean stateData) {

        if (StringUtilsPlus.isBlank(currentData.getSource())) {
            currentData.setSource(stateData.getSource());
        }

        if (StringUtilsPlus.isBlank(currentData.getDs())) {
            currentData.setDs(stateData.getDs());
        }

        if (StringUtilsPlus.isBlank(currentData.getApp_id())) {
            currentData.setApp_id(stateData.getApp_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getPlatform())) {
            currentData.setPlatform(stateData.getPlatform());
        }

        if (StringUtilsPlus.isBlank(currentData.getAd_type())) {
            currentData.setAd_type(stateData.getAd_type());
        }

        if (StringUtilsPlus.isBlank(currentData.getAd_source_channel())) {
            currentData.setAd_source_channel(stateData.getAd_source_channel());
        }

        if (StringUtilsPlus.isBlank(currentData.getCreat_id())) {
            currentData.setCreat_id(stateData.getCreat_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getCamp_id())) {
            currentData.setCamp_id(stateData.getCamp_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getPlacement_id())) {
            currentData.setPlacement_id(stateData.getPlacement_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getEcpm_target())) {
            currentData.setEcpm_target(stateData.getEcpm_target());
        }

        if (StringUtilsPlus.isBlank(currentData.getBid_type())) {
            currentData.setBid_type(stateData.getBid_type());
        }

//        if (StringUtilsPlus.isBlank(currentData.getCategory())) {
//            currentData.setCategory(stateData.getCategory());
//        }

        if (StringUtilsPlus.isBlank(currentData.getIs_predict())) {
            currentData.setIs_predict(stateData.getIs_predict());
        }

        if (StringUtilsPlus.isBlank(currentData.getCompute_ctr())) {
            currentData.setCompute_ctr(stateData.getCompute_ctr());
        }

        if (StringUtilsPlus.isBlank(currentData.getCompute_cvr())) {
            currentData.setCompute_cvr(stateData.getCompute_cvr());
        }

        if (StringUtilsPlus.isBlank(currentData.getPredict_cvr())) {
            currentData.setPredict_cvr(stateData.getPredict_cvr());
        }

        if (StringUtilsPlus.isBlank(currentData.getPredict_ctr())) {
            currentData.setPredict_ctr(stateData.getPredict_ctr());
        }

        if (StringUtilsPlus.isBlank(currentData.getIncome_is_ocpm())){
            currentData.setIncome_is_ocpm("0");
        }

        if (StringUtilsPlus.isBlank(currentData.getIncome_compute_ecpm())){
            currentData.setIncome_compute_ecpm("0");
        }

        if (StringUtilsPlus.isBlank(currentData.getIncome_ocpm_cpa_price())){
            currentData.setIncome_ocpm_cpa_price("0");
        }

        if (StringUtilsPlus.isBlank(currentData.getDsp_conversion_target())){
            currentData.setDsp_conversion_target("0");
        }


        if (StringUtilsPlus.isBlank(currentData.getLayer_id())) {
            currentData.setLayer_id(stateData.getLayer_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getExperiment_id())) {
            currentData.setExperiment_id(stateData.getExperiment_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getAlgorithm_id())) {
            currentData.setAlgorithm_id(stateData.getAlgorithm_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getAlgorithm_version())) {
            currentData.setAlgorithm_version(stateData.getAlgorithm_version());
        }

        if (StringUtilsPlus.isBlank(currentData.getCold_start_state())) {
            currentData.setCold_start_state(stateData.getCold_start_state());
        }

        if (StringUtilsPlus.isBlank(currentData.getExperiment_bucket_id())) {
            currentData.setExperiment_bucket_id(stateData.getExperiment_bucket_id());
        }

        if (StringUtilsPlus.isBlank(currentData.getExperiment_bucket_type())) {
            currentData.setExperiment_bucket_type(stateData.getExperiment_bucket_type());
        }

        if (StringUtilsPlus.isBlank(currentData.getVid())) {
            currentData.setVid(stateData.getVid());
        }

//        if (StringUtilsPlus.isBlank(currentData.getRequestId())) {
//            currentData.setRequestId(stateData.getRequestId());
//        }

        if (StringUtilsPlus.isBlank(currentData.getPrice())) {
            currentData.setPrice(stateData.getPrice());
        }

        if (0 == currentData.getTime_stamp()) {
            currentData.setTime_stamp(stateData.getTime_stamp());
        }

        if (0 == currentData.getReq_timestamp()) {
            currentData.setReq_timestamp(stateData.getReq_timestamp());
        }

        return currentData;

    }
}
