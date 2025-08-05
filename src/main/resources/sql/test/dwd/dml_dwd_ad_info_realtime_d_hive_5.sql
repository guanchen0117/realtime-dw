INSERT INTO test_realtime_dwd.dwd_ad_info_realtime_d0_5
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
    ,substr(server_time,1,10)
    ,substr(server_time,12,2)
    ,CASE WHEN category ='endcard' AND analysis_sub_category = 'show' THEN 'show'
          WHEN category ='endcard' AND analysis_sub_category = 'close' THEN 'close'
          WHEN category ='endcard' AND analysis_sub_category = 'click' THEN 'click'
          WHEN category ='respond' AND analysis_sub_category = '1' THEN 'response'
          WHEN category ='respond' AND analysis_sub_category <> '1' THEN 'request_not_response'
          WHEN category ='companion' AND analysis_sub_category='click' THEN 'companion_click'
          WHEN category ='skip' THEN 'play_interrupt'
          WHEN category ='app_install_end' AND analysis_sub_category = '1' THEN 'install_end_success'
          WHEN category ='app_install_end' AND analysis_sub_category <> '1' THEN 'install_end_fail'
          WHEN category ='app_install_start' AND analysis_sub_category = '1' THEN 'install_start_success'
          WHEN category ='app_install_start' AND analysis_sub_category <> '1' THEN 'install_start_fail'
          WHEN category ='download_end' AND analysis_sub_category = '1' THEN 'download_end_success'
          WHEN category ='download_end' AND analysis_sub_category <> '1' THEN 'download_end_fail'
          WHEN category ='loadstart' THEN 'loadstart' ELSE 'sigmob_else' END AS category
FROM
    realtime_dwd.kafka_dwd_ad_info_realtime_d0_5