package com.sigmob.realtime.constant;

/**
 * @author: guanchen.yang
 * @date: 2022-04-12 20:47
 **/
public class CommonConstant {

    public static final String DEFAULT_DATA_DATE = "1970-01-01";
    // 解析原始日志的信息
    public static final String ORIGINAL_LOG_COLUMN_SEPARATOR = "~";
    public static final String UNDERLINE_SEPARATOR = "_";
    public static final String VERTICAL_MOULDING_SEPARATOR = "|";
    // 算法的分隔符
    public static final String ALGORITHM_SEPARATOR = ",";
    // 信息流数据信息
    public static final String INFORMATION_FLOW_KEY = "dsp_req_info";
    public static final String INFORMATION_FLOW_AD_LIST = "ad_list";
    public static final String INFORMATION_FLOW_DSP_REQUEST_AD_COUNT = "dsp_request_adcount";
    public static final String SERVER_TIME_KEY = "server_time";
    // 算法相关信息
    public static final String ALGORITHM_SUFFIX = "_unfold";
    public static final String LAYER_ID_KEY = "layer_id";
    public static final String EXPERIMENT_ID_KEY = "experiment_id";
    public static final String ALGORITHM_ID_KEY = "algorithm_id";
    public static final String EXPERIMENT_BUCKET_TYPE_KEY = "experiment_bucket_type";
    public static final String EXPERIMENT_BUCKET_ID_KEY = "experiment_bucket_id";
    public static final String PRODUCT_ID_KEY = "product_id";
    public static final String TIMESTAMP_KEY = "timestamp";
    public static final String TIME_STAMP_KEY = "time_stamp";
    public static final String SOURCE_KEY = "source";
    public static final String DS_KEY = "ds";
    public static final String GID_KEY = "gid";
    public static final String APPS_KEY = "apps";
    public static final String APP_ID_KEY = "app_id";

    public static final String PLACEMENT_ID_KEY = "placement_id";

    public static final String AD_TYPE_KEY = "ad_type";
    public static final String AD_INFO_CLICK_AREA_KEY ="ad_info_click_area";
    public static final String AD_INFO_CLICK_SCENE_KEY ="ad_info_click_scene";
    public static final String AD_INFO_TEMPLATE_ID_KEY ="ad_info_template_id";
    public static final String AD_INFO_ACCPT_IDS_KEY = "ad_info_accpt_ids";
    public static final String ANALYSIS_SUB_CATEGORY_KEY = "analysis_sub_category";
    public static final String OS_KEY = "os";
    //    public static final String TIMESTAMP_KEY = "timestamp";
    public static final String IOS_KEY = "ios";

    public static final String OHOS_KEY = "ohos";
    public static final String VID_KEY = "vid";
    public static final String REQUEST_ID_KEY = "request_id";

    public static final String ADX_TRANSFORM_TYPE_KEY = "adx_transform_type";
    public static final String PAYLOAD_KEY = "payload";
    public static final String HB_TYPE_KEY = "hb_type";
    public static final String HB_PRICE_FOR_SSP_KEY = "hb_price_for_ssp";
    public static final String AD_SOURCE_CHANNEL_KEY = "ad_source_channel";
    public static final String IS_CPT_CLICK_KEY = "is_cpt_click";
    public static final String AD_INFO_SLD_KEY = "ad_info_sld";
    public static final String AD_INFO_COORDINATE_KEY = "ad_info_coordinate";

    public static final String FLOW_ACCESS_MODE_KEY = "flow_access_mode";

    public static final String SSP_PLACEMENT_ID_KEY = "ssp_placement_id";

    public static final String API_APP_ID_KEY = "api_app_id";

    public static final String API_PLACEMENT_ID_KEY = "api_placement_id";

    public static final String DEVICE_SYSTEM_VERSION_KEY = "device_system_version";

    public static final String SDK_VERSION_KEY = "sdk_version";

    public static final String INCOME_BID_TYPE_KEY = "income_bid_type";
    public static final String RESPONSE_KEY = "response";
    public static final String HB_ID_KEY = "hb_id";
    public static final String SETTLEMENT_MODE_KEY = "settlement_mode";
    public static final String CATEGORY_KEY = "category";
    public static final String UNIQUE_ID_KEY = "unique_id";
    public static final String API_PLACEMENT_ID = "api_placement_id";
    public static final String DSP_TASK_ID = "dsp_task_id";
    public static final String REQUEST_TIME_KEY = "request_time";
    public static final String S_PRICE_KEY = "s_price";
    public static final String O_PRICE_KEY = "o_price";
    public static final String ANALYSIS_CLOSE_CARD_KEY = "analysis_close_card";
    public static final String ANALYSIS_CLOSE_CARD_VALUE = "closecard";

    public static final String ANALYSIS_SUB_CATEGORY = "analysis_sub_category";
    public static final String EVENT_KEY = "event";
    public static final String MESSAGE_KEY = "message";
    public static final String DEVICE_ID_KEY = "device_id";
    public static final String UID_KEY = "uid";

    public static final String REASON_CODE_KEY = "error_info_channel_response_code";


    public static final String IDFA_KEY = "idfa";
    public static final String IDFV_KEY = "idfv";
    public static final String GOOGLE_AID_KEY = "google_aid";
    public static final String IMEI_KEY = "imei";
    public static final String ANDROID_ID_KEY = "ANDROID_ID";
    public static final String OAID_KEY = "oaid";
    public static final String IS_WIDEN_KEY = "is_widen";
    // 元数据 key
    public static final String META_DATA_CONFIG_MAP_STATE_KEY = "metaDataConfig%s";

    // API媒体结算收入解密的key
    public static final String SUPPLY_API_PRICE_PUBLIC_KEY = "supplyAPIPricePublicKey";

    //  3号点事件内容
    public static final String CATEGORY_REQUEST_VALUE = "request_not_response";
    public static final String CATEGORY_RESPONSE_VALUE = "response";

    public static final String SIGMOB_CHANNEL_ID = "1000";

    public static final String PREFIX_PROPERTIES_CONSTANT = "c1-dwd-%s.properties";

    public static final String CONFIG_ENV_PARAMS_CONSTANT = "config_path";

    public static final String META_DQL_PATH = "meta_dql_path";

    public static final String API_PRICE_PUBLIC_KEY_PATH = "api_price_pk_path";

    public static final String REALTIME_KAFKA_DDL_PATH = "realtime_kafka_ddl_path";

    public static final String REALTIME_HIVE_DDL_PATH = "realtime_hive_ddl_path";

    public static final String REALTIME_HIVE_DML_PATH = "realtime_hive_dml_path";

    public static final String REALTIME_DWD_REPORT_DDL_ELSE_PATH = "realtime_dwd_report_ddl_else";

    public static final String REALTIME_DWD_REPORT_DDL_HB_PATH = "realtime_dwd_report_ddl_hb";

    public static final String REALTIME_DWD_REPORT_DDL_REQUEST_PATH = "realtime_dwd_report_ddl_request";

    public static final String REALTIME_DWD_REPORT_DDL_RESPONSE_PATH = "realtime_dwd_report_ddl_response";

    public static final String REALTIME_DWS_REPORT_ELSE_DDL_PATH = "realtime_dws_report_else_ddl";

    public static final String REALTIME_DWS_REPORT_HB_DDL_PATH = "realtime_dws_report_hb_ddl";

    public static final String REALTIME_DWS_REPORT_REQUEST_DDL_PATH = "realtime_dws_report_request_ddl";

    public static final String REALTIME_DWS_REPORT_RESPONSE_DDL_PATH = "realtime_dws_report_response_ddl";

    public static final String REALTIME_DWS_REPORT_DML_ELSE_PATH = "realtime_dws_report_dml_else";

    public static final String REALTIME_DWS_REPORT_DML_HB_PATH = "realtime_dws_report_dml_hb";

    public static final String REALTIME_DWS_REPORT_DML_REQUEST_PATH = "realtime_dws_report_dml_request";

    public static final String REALTIME_DWS_REPORT_DML_RESPONSE_PATH = "realtime_dws_report_dml_response";


    public static final String RESPONSE_3_STATE_NAME = "response3State";

    public static final String START_8_STATE_NAME = "start8State";

    public static final String CLICK_8_STATE_NAME = "click8State";

    public static final String C1_REDIS_CATEGORY_KEY = "c1_realtime_%s_%s";

    public static final String C1_REDIS_UNUSUAL_CATEGORY_KEY = "c1_unusual_realtime_%s_%s";


    public static final String ACTIVE_EVENT = "active";

    public static final String RESPONSE_EVENT = "response";

    public static final String REQUEST_EVENT = "request_not_response";

    public static final String REQUEST_KEY = "request";

    public static final String DPBACK_EVENT = "dpback";

    public static final String CLICK_EVENT = "click";

    public static final String START_EVENT = "start";

    public static final String DWS_ELSE_KEY = "else";

    public static final String DWS_HB_KEY = "hb";

    public static final String DWS_REQUEST_KEY = "request";

    public static final String DWS_RESPONSE_KEY = "response";

    public static final String LOG_3 = "3";

    public static final String LOG_8 = "8";

    public static final String DEFAULT_POOL_NAME = "flink-redis";

    public static final String DWD_REDIS_POOL_NAME = "dwd_redis_pool_name";

    public static final String SIGMOB_DWD_REDIS_POOL_NAME = "sigmob_dwd_redis_pool_name";

    public static final String DISTINCT_DWD_REDIS_POOL_NAME = "distinct_dwd_redis_pool_name";

    public static final String DWD_RETRY_POOL_NAME = "dwd_retry_redis_pool_name";

    public static final String DWD_UNUSUAL_3_POOL_NAME = "dwd_unusual_3_redis_pool_name";

    public static final String DWD_RETRY_8_POOL_NAME = "dwd_retry_8_redis_pool_name";

    public static final String DWD_UNUSUAL_8_POOL_NAME = "dwd_unusual_8_redis_pool_name";


    public static final String IS_UPDATE = "isUpdate";

    public static final String NO_UPDATE = "noUpdate";

    // 展开操作
    public static final String WIDEN_CODE_10000 = "10000";

    // 34号点 竞胜价信息打宽到 3号点
    public static final String WIDEN_CODE_10001 = "10001";

    // 35号点 HB对外出价打宽到 3号点
    public static final String WIDEN_CODE_10002 = "10002";

    //
    public static final String WIDEN_CODE_10002_AND_10003 = "10002|10003";

    // 3号点 ADX数据打宽到 8号点
    public static final String WIDEN_CODE_10003 = "10003";

    // 3号点 ADX数据打宽到 5号点
    public static final String WIDEN_CODE_10004 = "10004";

    // 8号点 曝光数据打宽到 8号点激活
    public static final String WIDEN_CODE_10005 = "10005";

    // 1号点 设备信息补齐到 3号点
    public static final String WIDEN_CODE_10006 = "10006";

    // 点号
    public static final String NUMBER_POINT_1 = "1";

    public static final String NUMBER_POINT_13 = "13";

    public static final String NUMBER_POINT_10 = "10";

    public static final String NUMBER_POINT_3 = "3";
    public static final String NUMBER_POINT_5 = "5";

    public static final String NUMBER_POINT_106 = "106";
    public static final String NUMBER_POINT_8 = "8";
    public static final String NUMBER_POINT_34 = "34";
    public static final String NUMBER_POINT_35 = "35";

    // kafka_table constant
    public static final String KAFKA_TABLE_CONSTANT = "$KAFKA_TABLE";

    public static final String HIVE_CATALOG_NAME = "sig_hive_catalog_%s";

    public static final String HIVE_DATABASE_NAME = "realtime_dwd";

    public static final String TEST_HIVE_DATABASE_NAME = "test_realtime_dwd";


}
