package com.sigmob.realtime.process;

import com.alibaba.fastjson.JSONObject;
import com.google.common.base.Charsets;
import com.sigmob.realtime.utils.*;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.codec.binary.StringUtils;

import javax.crypto.BadPaddingException;
import javax.crypto.Cipher;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.APPS_KEY;

/**
 * @author: guanchen.yang
 * @date: 2022-09-17 10:33
 **/
public class ProcessSettlementPrice {
    private static final String SECRET_AES_MODE_ECB = "ECB";
    private static final String SECRET_AES_PADDING = "PKCS5Padding";

    private static final Map<String, String> SECRET_MAP = new HashMap<>();
    private static final Map<String, String> STANDARD_API_SECRET_MAP = new HashMap<>(16384);
    private static final String VIVO_API_PRICE_E_KEY = "c65b81498d084c179edf9742e07736cc";
    private static final String VIVO_API_PRICE_I_KEY = "2576816251894fad90291f10cb159a6b";


    /**
     * 懂球帝价格解密
     */
    private static final ThreadLocal<GooglePriceCrypto.Price> DONGQIUDI_PRICE_PARSER = ThreadLocal.withInitial(() -> {
        String eKey = "7b3aec1e5ff036e841eef1a8d6fbf8d7";
        String iKey = "f6d4c47ffc3dc7d96f4a1ab8e141be61";
        try {
            return new GooglePriceCrypto.Price(
                    new GooglePriceCrypto.Keys(
                            new SecretKeySpec(eKey.getBytes(), "HmacSHA1"),
                            new SecretKeySpec(iKey.getBytes(), "HmacSHA1")));
        } catch (InvalidKeyException e) {
            e.printStackTrace();
        }
        return null;
    });

    /**
     * p解密
     */
    private static final CryptoByAesAndBase64 P_DECIPHER = new CryptoByAesAndBase64();
    private static final String P_KEY = "Pr2df@*sgm&^b+k%";

    /**
     * 金山wps价格解密
     */
    private static final ThreadLocal<GooglePriceCrypto.Price> WPS_PRICE_PARSER = ThreadLocal.withInitial(() -> {
        String eKey = "kingsoft";
        String iKey = "adx";
        try {
            return new GooglePriceCrypto.Price(
                    new GooglePriceCrypto.Keys(
                            new SecretKeySpec(eKey.getBytes(), "HmacSHA1"),
                            new SecretKeySpec(iKey.getBytes(), "HmacSHA1")));
        } catch (InvalidKeyException e) {
            e.printStackTrace();
        }
        return null;
    });

    /**
     * Gromore 价格解密
     */
    private static final ThreadLocal<GooglePriceCrypto.Price> GROMORE_PRICE_PARSER = ThreadLocal.withInitial(() -> {
        String eKey = "5678dcba1234abcd5678dcba1234abcd";
        String iKey = "ebcd1234efgh5678ebcd1234efgh5678";
        try {
            return new GooglePriceCrypto.Price(
                    new GooglePriceCrypto.Keys(
                            new SecretKeySpec(eKey.getBytes(), "HmacSHA1"),
                            new SecretKeySpec(iKey.getBytes(), "HmacSHA1")));
        } catch (InvalidKeyException e) {
            e.printStackTrace();
        }
        return null;
    });

    static {
        SECRET_MAP.put("1", "c5917f59c3a5491a95b48abb61dbf906");
        SECRET_MAP.put("2", "7ea1d902f751d149d4dd32596ab9f42d");
        SECRET_MAP.put("3", "03498cea3f553095302cb2276185d68f");
        SECRET_MAP.put("3_2", "3202431c2e681a3d467cad70c247da0f");
        SECRET_MAP.put("5", "P4cEHNukHzxpa37eijCBoVMV9ecPe57Y");
        SECRET_MAP.put("8", "07670802312c4ee165b2cf27b65ae4f9");
        SECRET_MAP.put("11", "454ce64dca5b5161");
        SECRET_MAP.put("14", "nLNAtDq6P6uoOiOjmmX8+g==");
        SECRET_MAP.put("20", "9249fd8e782db19834e2e2efecced59f");
    }

    static {
        STANDARD_API_SECRET_MAP.put("29106", "22d0141b0b9b7bb8a727ba8bd179afa7");
        STANDARD_API_SECRET_MAP.put("29175", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29164", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("29189", "22d0141b0b9b7bb8a727ba8bd179afa7");
        STANDARD_API_SECRET_MAP.put("29160", "22d0141b0b9b7bb8a727ba8bd179afa7");
        STANDARD_API_SECRET_MAP.put("29169", "f19744b4f919c7cbe56260a48517ad2d");
        STANDARD_API_SECRET_MAP.put("29190", "f19744b4f919c7cbe56260a48517ad2d");
        STANDARD_API_SECRET_MAP.put("29153", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29152", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29155", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29144", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29257", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29256", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29305", "f19744b4f919c7cbe56260a48517ad2d");
        STANDARD_API_SECRET_MAP.put("29306", "22d0141b0b9b7bb8a727ba8bd179afa7");
        STANDARD_API_SECRET_MAP.put("29269", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29268", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29267", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29252", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29258", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29255", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29254", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29253", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29251", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29250", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29249", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29246", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29243", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29242", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29241", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29240", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29239", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29238", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29237", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29235", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29215", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29147", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29135", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29139", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29142", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29259", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29323", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29409", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29410", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29411", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29408", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29412", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29413", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29407", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29406", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29405", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29404", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29403", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29402", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29401", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29400", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29448", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29447", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29446", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29445", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29454", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29444", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29443", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29362", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29440", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29442", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29363", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29441", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29211", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29154", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29245", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29439", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29438", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29437", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29436", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29451", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29501", "bda5a20315f304c75ccb9c6b3cd0c3bd");
        STANDARD_API_SECRET_MAP.put("29507", "f19744b4f919c7cbe56260a48517ad2d");
        STANDARD_API_SECRET_MAP.put("29506", "22d0141b0b9b7bb8a727ba8bd179afa7");
        STANDARD_API_SECRET_MAP.put("29322", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29512", "f19744b4f919c7cbe56260a48517ad2d");
        STANDARD_API_SECRET_MAP.put("29511", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29509", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29510", "1806d2bbd35162c40e6aca2b8d7053a3");
        STANDARD_API_SECRET_MAP.put("29212", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29174", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29148", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29216", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29214", "73d26900dde72a56ef45aabcd3e88da1");
        STANDARD_API_SECRET_MAP.put("29163", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("29534", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("29537", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("29538", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("29806", "4676c84dd75d11a8ddddc9ec2adc5f1b");
        STANDARD_API_SECRET_MAP.put("29808", "4676c84dd75d11a8ddddc9ec2adc5f1b");
        STANDARD_API_SECRET_MAP.put("30071", "54c173ed395eb1bf4eb5b0353e9d2281");
        STANDARD_API_SECRET_MAP.put("30069", "54c173ed395eb1bf4eb5b0353e9d2281");
        STANDARD_API_SECRET_MAP.put("30077", "54c173ed395eb1bf4eb5b0353e9d2281");
        STANDARD_API_SECRET_MAP.put("34544", "b7c645ed80201cfeacbf1716ce827e87");
        STANDARD_API_SECRET_MAP.put("34545", "b7c645ed80201cfeacbf1716ce827e87");
        STANDARD_API_SECRET_MAP.put("46035", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46041", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46040", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46039", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46038", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46037", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("46036", "5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("48494", "a8fa48dc5b139e12296eadc8f7dfb155");
        STANDARD_API_SECRET_MAP.put("48493", "a8fa48dc5b139e12296eadc8f7dfb155");
        STANDARD_API_SECRET_MAP.put("49365", "cb8400d6892d244c30a35100d83958a3");
        STANDARD_API_SECRET_MAP.put("50835", "90ab112caecffd995d040fa521254905");
        STANDARD_API_SECRET_MAP.put("50834", "90ab112caecffd995d040fa521254905");
        STANDARD_API_SECRET_MAP.put("51044", "10b26801803063eea1d15a041c8bc18b");
        STANDARD_API_SECRET_MAP.put("50912", "4875d4ffb28536abd102e4e451b356ef");
        STANDARD_API_SECRET_MAP.put("51488", "48a8773f10f4136ab1e361579ff952a9");
        STANDARD_API_SECRET_MAP.put("51752", "cce7f0e59204e4a099a8e93c034c92ba");
        STANDARD_API_SECRET_MAP.put("51871", "220ed17166d5bd86e2d730d555ed99df");
        STANDARD_API_SECRET_MAP.put("52862","5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("52859","5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("53567","2a114b526b26b197d32d9c9cf7899d6e");
        STANDARD_API_SECRET_MAP.put("53566","2a114b526b26b197d32d9c9cf7899d6e");
        STANDARD_API_SECRET_MAP.put("53565","2a114b526b26b197d32d9c9cf7899d6e");
        STANDARD_API_SECRET_MAP.put("53560","2a114b526b26b197d32d9c9cf7899d6e");
        STANDARD_API_SECRET_MAP.put("57183","5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("57182","5062f5b5235e2f012b629111dbc6df63");
        STANDARD_API_SECRET_MAP.put("61132","29a2f31ea158145843ec0ad8e6efb029");
        STANDARD_API_SECRET_MAP.put("62645","628b7cd249f37bc4dbe418b17ce1f384");


    }

    public static String parseSettlePriceSupply(Map<String, String> payload, String priceKey, JSONObject apiPricePk) {
        String sEffective = String.valueOf(payload.get("s_effective"));
        String fType = String.valueOf(payload.get("f_type"));
        String appId = String.valueOf(payload.get(APPS_KEY).split("_")[1]);
        String cipherText = String.valueOf(payload.get(priceKey));
        return parseSupplyPrice(sEffective, fType, cipherText, appId, apiPricePk);
    }

    private static String parseSupplyPrice(String sEffective, String fType, String cipherText, String appId, JSONObject apiPricePk) {
        if (StringUtilsPlus.isBlank(cipherText)) {
            return null;
        }
        switch (sEffective) {
            case "1":
                try {
                    switch (fType) {
                        case "20":
                            try {
                                return String.valueOf(Integer.parseInt(cipherText));
                            } catch (Exception e) {
                                try {
                                    return P_DECIPHER.decrypt(SECRET_MAP.get(fType), cipherText);
                                } catch (Exception e1) {
                                    return null;
                                }
                            }
                        case "0":
                            /*
                            旧：原值
                            新：p加密
                             */
                            try {
                                return String.valueOf(Integer.parseInt(cipherText));
                            } catch (Exception e) {
                                try {
                                    return P_DECIPHER.decrypt(P_KEY, cipherText);
                                } catch (Exception e1) {
                                    return null;
                                }
                            }
                        case "12":
                            return cipherText;
                        case "1":
                            return decrypt(SECRET_MAP.get(fType).substring(0, 16), cipherText, SECRET_AES_MODE_ECB);
                        case "2":
                        case "5":
                        case "8":
                            return AesUtils.decryptWithUrlSafe(SECRET_MAP.get(fType), cipherText);
                        case "3":
//                            AesUtils.decryptWithUrlSafe()
                            return AesUtils.decryptWithUrlSafe(STANDARD_API_SECRET_MAP.getOrDefault(appId, apiPricePk.getString(appId)), cipherText);

//                        try {
//                            String result = AesUtils.decryptWithUrlSafe(SECRET_MAP.get(fType), cipherText);
//                            if (StringUtilsPlus.isNotBlank(result)) {
//                                return result;
//                            }
//                            return AesUtils.decryptWithUrlSafe(SECRET_MAP.get("3_2"), cipherText);
//                        } catch (Exception e) {
//                            return AesUtils.decryptWithUrlSafe(SECRET_MAP.get("3_2"), cipherText);
//                        }
                        case "6":
                            return String.valueOf(DONGQIUDI_PRICE_PARSER.get().decodePriceMicros(cipherText));
                        case "10":
                            return String.valueOf(WPS_PRICE_PARSER.get().decodePriceValue(cipherText));
                        case "22":
                            return String.valueOf(GROMORE_PRICE_PARSER.get().decodePriceMicros(cipherText));
                        case "11":
                            return AesUtils.decryptUnPaddingWithUrlSafe(SECRET_MAP.get(fType), cipherText).split("\\|")[0];
                        case "14":
                            return decryptHuaweiData(cipherText, SECRET_MAP.get(fType));
                        case "18":
                            return String.valueOf(VivoPriceCrypto.urlSafeDecode(cipherText, VIVO_API_PRICE_E_KEY, VIVO_API_PRICE_I_KEY));
                        default:
                            return cipherText;
                    }
                } catch (Exception e) {
                    return null;
                }
            case "0":
            case "2":
                    /*
                    旧：原值
                    新：p加密
                     */
                if ("20".equals(fType)) {
                    try {
                        return String.valueOf(Integer.parseInt(cipherText));
                    } catch (Exception e) {
                        try {
                            return P_DECIPHER.decrypt(SECRET_MAP.get(fType), cipherText);
                        } catch (Exception e1) {
                            return null;
                        }
                    }
                } else {
                    try {
                        return String.valueOf(Integer.parseInt(cipherText));
                    } catch (Exception e) {
                        try {
                            return P_DECIPHER.decrypt(P_KEY, cipherText);
                        } catch (Exception e1) {
                            return null;
                        }
                    }
                }

            default:
                return cipherText;
        }
    }

    public static String decrypt(String key, String ciphertext, String secretAesMode) throws Exception {
        return decrypt(key, AesUtils.hexStringToByte(ciphertext), secretAesMode);
    }

    public static String decrypt(String key, byte[] cipher, String secretAesMode) {
        return StringUtils.newStringUtf8(AesUtils.decrypt(secretAesMode, SECRET_AES_PADDING, StringUtils.getBytesUtf8(key), null, cipher));
    }

    private static String decryptHuaweiData(String encryptedPrice, String key) {
        byte[] tt = null;
        try {
            tt = Hex.decodeHex(encryptedPrice.toCharArray());
        } catch (DecoderException e) {
            e.printStackTrace();
        }
        if (null != tt) {
            byte[] iv = new byte[16];
            byte[] cipherText = new byte[tt.length - 16];
            System.arraycopy(tt, 0, iv, 0, 16);
            System.arraycopy(tt, 16, cipherText, 0, cipherText.length);

            try {
                IvParameterSpec ivSpec = new IvParameterSpec(iv);
                SecretKeySpec skeySpec = new SecretKeySpec(Base64.decodeBase64(key), "AES");
                Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
                cipher.init(Cipher.DECRYPT_MODE, skeySpec, ivSpec);
                byte[] result = cipher.doFinal(cipherText);
                if (null != result && result.length > 0) {
                    return new String(result, Charsets.UTF_8);
                }
            } catch (NoSuchAlgorithmException | InvalidKeyException | BadPaddingException | IllegalBlockSizeException |
                     InvalidAlgorithmParameterException | NoSuchPaddingException e) {
                e.printStackTrace();
            }
        }
        return null;
    }

}
