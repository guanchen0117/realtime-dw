package com.sigmob.realtime.utils;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.Properties;

import static com.sigmob.realtime.constant.CommonConstant.PREFIX_PROPERTIES_CONSTANT;

/**
 * @author: guanchen.yang
 * @date: 2022-04-12 20:46
 **/
@Slf4j
public class PropertiesUtil {

    public static ParameterTool getPropertiesConfig(ParameterTool parameters, String configName) throws IOException {
        String configPath = parameters.get(configName);
        System.out.println(configPath);
        if (!StringUtilsPlus.isBlank(configPath)) {
            return ParameterTool.fromPropertiesFile(configPath);
        } else {
            throw new IOException(String.format("The properties is empty! | %s", configPath));
        }

    }

}
