package com.sigmob.realtime.utils;

import org.apache.commons.lang3.StringUtils;

/**
 * @author: guanchen.yang
 * @date: 2022-04-13 21:54
 **/
public class StringUtilsPlus {

    private static final String[] NULL_STRS = {"-", "_", "null", "NULL"};

    public static boolean isNotBlank(String str) {
        boolean result = false;
        if (str != null && StringUtils.isNotBlank(str.trim())) {
            str = str.trim();

            for (String nullValue : NULL_STRS) {
                if (str.equals(nullValue)) {
                    return false;
                }
            }
            result = true;
        }
        return result;
    }

    public static boolean isBlank(String str) {
        return !isNotBlank(str);
    }

    /**
     * 取最大的String
     *
     * @param params
     * @return
     */
    public static String getMaxString(String[] params) {
        String result = null;
        for (String str : params) {
            if (result == null || str.compareTo(result) > 0) {
                result = str;
            }
        }
        return result;
    }

}
