INSERT INTO realtime_dwd.dwd_ad_info_realtime_d0_5
SELECT
     app_id                       
    ,gid                          
    ,vid
    ,unique_id
    ,request_id                   
    ,time_stamp
    ,placement_id  
    ,os               
    ,request_ip                   
    ,ad_source_channel            
    ,ip                           
    ,ad_source_channel_name       
    ,ad_type                      
    ,api_app_id                   
    ,api_placement_id             
    ,api_deal_id                  
    ,campain_id                   
    ,creat_id                     
    ,flow_access_mode             
    ,product_id                   
    ,device_info_carrier_code     
    ,device_info_wmsession_id     
    ,app_version                  
    ,ad_info_coordinate           
    ,ad_info_click_area           
    ,ad_info_click_scene          
    ,ad_info_exp_time             
    ,ad_info_video_time           
    ,ad_info_begin_time           
    ,analysis_sdk_interact_type   
    ,analysis_sub_category        
    ,time_zone                    
    ,analysis_content             
    ,analysis_is_final_click      
    ,analysis_target_package_name 
    ,adx_m_req_id                 
    ,adx_ad_response_count        
    ,adx_response_count           
    ,adx_version                  
    ,idfa                         
    ,idfv                         
    ,google_aid                   
    ,imei                         
    ,android_id                   
    ,msa_oaid                     
    ,device_name                  
    ,device_brand                 
    ,device_vendor                
    ,server_time
    ,payload
    ,ad_info_has_cpt
    ,ad_info_accpt_ids
    ,ad_info_atcpt_ids
    ,ad_info_c_width
    ,ad_info_c_height
    ,ad_info_area_x
    ,ad_info_area_y
    ,ad_info_area_w
    ,ad_info_area_h
    ,ad_info_xbtn_x
    ,ad_info_xbtn_y
    ,ad_info_xradius
    ,ad_info_sld
    ,ad_info_errclk_rate
    ,ad_info_is_errclk
    ,ad_info_template_id
    ,sdk_version
    ,CASE WHEN category ='app_install_end' AND analysis_sub_category = '1' THEN 'install_end_success'
          WHEN category ='app_install_end' AND analysis_sub_category <> '1' THEN 'install_end_fail'
          WHEN category ='app_install_start' AND analysis_sub_category = '1' THEN 'install_start_success'
          WHEN category ='app_install_start' AND analysis_sub_category <> '1' THEN 'install_start_fail'
          WHEN category ='download_end' AND analysis_sub_category = '1' THEN 'download_end_success'
          WHEN category ='download_end' AND analysis_sub_category <> '1' THEN 'download_end_fail'
          WHEN category ='loadstart' THEN 'loadstart'
          WHEN category IN ('vopen','start','play','skip','click','endcard','ad_close','close','finish') THEN category
          ELSE category END AS category_details
    ,substr(server_time,1,10)
    ,substr(server_time,12,2)
    ,'sigmob' AS category
FROM
    realtime_dwd.kafka_dwd_ad_info_realtime_d0_5