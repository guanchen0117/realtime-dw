package com.sigmob.realtime.utils;

import org.apache.flink.api.java.utils.ParameterTool;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-17 20:18
 **/
public class MysqlUtils {

    private static String uriTmp = "jdbc:mysql://%s/bdweb_v2?useUnicode=true&characterEncoding=UTF-8&autoReconnect=true&useSSL=false&zeroDateTimeBehavior=convertToNull&connectTimeout=60000&socketTimeout=60000";

    private static String sigmobURITmp = "jdbc:mysql://%s/sigmob_web?useUnicode=true&characterEncoding=UTF-8&autoReconnect=true&useSSL=false&zeroDateTimeBehavior=convertToNull&connectTimeout=60000&socketTimeout=60000";

    public static Connection init(ParameterTool params) throws Exception {
        Class.forName(params.get(MYSQL_DWD_META_DATA_DRIVER));
        Properties properties = new Properties();
        properties.setProperty("user", params.get(MYSQL_DWD_META_DATA_USER));
        properties.setProperty("password", params.get(MYSQL_DWD_META_DATA_PASSWORD));
        properties.setProperty("autoReconnect", "true");
        properties.setProperty("initialTimeoutautoReconnect", "60");
        properties.setProperty("connectTimeout", "600000");
        properties.setProperty("socketTimeout", "600000");

        return DriverManager.getConnection(String.format(uriTmp, params.get(MYSQL_DWD_META_DATA_HOST)), properties);
    }

    public static Connection initSigmob(ParameterTool params) throws Exception {
        Class.forName(params.get(MYSQL_SIGMOB_DRIVER));
        Properties properties = new Properties();
        properties.setProperty("user", params.get(MYSQL_SIGMOB_USER));
        properties.setProperty("password", params.get(MYSQL_SIGMOB_PASSWORD));
        properties.setProperty("autoReconnect", "true");
        properties.setProperty("initialTimeoutautoReconnect", "60");
        properties.setProperty("connectTimeout", "600000");
        properties.setProperty("socketTimeout", "600000");

        return DriverManager.getConnection(String.format(sigmobURITmp, params.get(MYSQL_SIGMOB_HOST)), properties);
    }
}
