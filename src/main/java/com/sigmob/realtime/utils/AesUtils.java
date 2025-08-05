package com.sigmob.realtime.utils;


import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.codec.binary.StringUtils;

import javax.crypto.BadPaddingException;
import javax.crypto.Cipher;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

public class AesUtils {
    private static final String ALGORITHM = "AES";
    private static final String SECRET_AES_MODE_ECB = "ECB";
    private static final String SECRET_AES_MODE_CBC = "CBC";
    private static final String SECRET_AES_PADDING = "PKCS5Padding";

    /**
     * 解密
     *
     * <p>byte[] -> byte[]
     *
     * @param mode       模式
     * @param padding    填充
     * @param key        密钥
     * @param iv         向量，如果模式不用向量，可传递null
     * @param ciphertext 密文
     * @return 明文
     */
    public static byte[] decrypt(String mode, String padding, byte[] key, byte[] iv, byte[] ciphertext) {
        return doBytes(mode, padding, key, iv, ciphertext, Cipher.DECRYPT_MODE);
    }

    private static byte[] doBytes(String mode, String padding, byte[] key, byte[] iv, byte[] input, int opMode) {
        Cipher cipher = createCipher(mode, padding, key, iv, opMode);
        try {
            return cipher.doFinal(input);
        } catch (IllegalBlockSizeException | BadPaddingException e) {
            throw new RuntimeException(e);
        }
    }

    private static Cipher createCipher(String mode, String padding, byte[] key, byte[] iv, int opMode) {
        SecretKeySpec keySpec = new SecretKeySpec(key, ALGORITHM);
        IvParameterSpec ivSpec = null;
        if (iv != null) {
            ivSpec = new IvParameterSpec(iv);
        }

        String transformation = ALGORITHM + "/" + mode + "/" + padding;
        Cipher cipher;
        try {
            cipher = Cipher.getInstance(transformation);
            cipher.init(opMode, keySpec, ivSpec);
            return cipher;
        } catch (NoSuchAlgorithmException
                | NoSuchPaddingException
                | InvalidKeyException
                | InvalidAlgorithmParameterException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 十六进制string转二进制byte[]
     */
    public static byte[] hexStringToByte(String s) throws Exception {
        byte[] baKeyword = new byte[s.length() / 2];
        for (int i = 0; i < baKeyword.length; i++) {
            baKeyword[i] = (byte) (0xff & Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16));
        }
        return baKeyword;
    }


    public static String encrypt(String secret, String text) {
        try {
            Cipher cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(secret.getBytes(), ALGORITHM));
            return new String(Base64.getEncoder().encode(cipher.doFinal(text.getBytes())));
        } catch (Exception e) {
            //LogUtil.localError("text:{} encrypt with secret:{} error:{}", text, secret, e.getMessage());
            e.printStackTrace();
            return null;
        }
    }

    /**
     * 加密
     *
     * <p>byte[] -> byte[]
     *
     * @param mode      模式
     * @param padding   填充
     * @param key       密钥
     * @param iv        向量，如果模式不用向量，可传递null
     * @param plaintext 明文
     * @return 密文
     */
    public static byte[] encrypt(
            String mode, String padding, byte[] key, byte[] iv, byte[] plaintext) {
        return doBytes(mode, padding, key, iv, plaintext, Cipher.ENCRYPT_MODE);
    }


    /**
     * 加密
     *
     * <p>InputStream -> OutputStream
     *
     * @param mode          模式
     * @param padding       填充
     * @param key           密钥
     * @param iv            向量，如果模式不用向量，可传递null
     * @param plaintextIn   明文的输入流
     * @param ciphertextOut 密文的输出流
     */
    public static void encrypt(
            String mode,
            String padding,
            byte[] key,
            byte[] iv,
            InputStream plaintextIn,
            OutputStream ciphertextOut) {
        doStream(mode, padding, key, iv, plaintextIn, ciphertextOut, Cipher.ENCRYPT_MODE);
    }

    /**
     * 解密
     *
     * <p>InputStream -> OutputStream
     *
     * @param mode         模式
     * @param padding      填充
     * @param key          密钥
     * @param iv           向量，如果模式不用向量，可传递null
     * @param ciphertextIn 密文输入流
     * @param plaintextOut 明文输出流
     */
    public static void decrypt(
            String mode,
            String padding,
            byte[] key,
            byte[] iv,
            InputStream ciphertextIn,
            OutputStream plaintextOut) {
        doStream(mode, padding, key, iv, ciphertextIn, plaintextOut, Cipher.DECRYPT_MODE);
    }

    /**
     * 解密
     *
     * <p>InputStream -> byte[]
     *
     * @param mode         模式
     * @param padding      填充
     * @param key          密钥
     * @param iv           向量，如果模式不用向量，可传递null
     * @param ciphertextIn 密文输入流
     * @return 明文
     */
    public static byte[] decrypt(
            String mode, String padding, byte[] key, byte[] iv, InputStream ciphertextIn) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        doStream(mode, padding, key, iv, ciphertextIn, output, Cipher.DECRYPT_MODE);
        return output.toByteArray();
    }

    private static void doStream(
            String mode,
            String padding,
            byte[] key,
            byte[] iv,
            InputStream input,
            OutputStream output,
            int opMode) {
        Cipher cipher = createCipher(mode, padding, key, iv, opMode);
        try {
            byte[] buf = new byte[1024];
            int numRead = 0;
            byte[] obuf = null;
            while ((numRead = input.read(buf)) >= 0) {
                obuf = cipher.update(buf, 0, numRead);
                if (obuf != null) {
                    output.write(obuf);
                    obuf = null;
                }
            }
            obuf = cipher.doFinal();
            if (obuf != null) {
                output.write(obuf);
            }
        } catch (IOException | IllegalBlockSizeException | BadPaddingException e) {
            throw new RuntimeException(e);
        }
    }

    public static String encryptWithUrlSafe(String key, String plaintext) {
        byte[] encryptBytes =
                AesUtils.encrypt(
                        SECRET_AES_MODE_ECB,
                        SECRET_AES_PADDING,
                        StringUtils.getBytesUtf8(key),
                        null,
                        StringUtils.getBytesUtf8(plaintext));

        return Base64.getUrlEncoder().withoutPadding().encodeToString(encryptBytes);
    }

    public static String decryptWithUrlSafe(String key, String encryptText) {
        return StringUtils.newStringUtf8(
                decrypt(
                        SECRET_AES_MODE_ECB,
                        SECRET_AES_PADDING,
                        StringUtils.getBytesUtf8(key),
                        null,
                        Base64.getUrlDecoder().decode(encryptText)));
    }

    public static String decryptUnPaddingWithUrlSafe(String key, String encryptText)
            throws DecoderException {
        byte[] keyBytes = StringUtils.getBytesUtf8(key);
        return StringUtils.newStringUtf8(
                AesUtils.decrypt(
                        SECRET_AES_MODE_CBC,
                        SECRET_AES_PADDING,
                        keyBytes,
                        keyBytes,
                        Hex.decodeHex(encryptText.toCharArray())));
    }

    public static void main(String[] args) {
        System.out.println(decryptWithUrlSafe("7ea1d902f751d149d4dd32596ab9f42d", "HTfIXv1GK1Qbr45a3ggXwQ"));
    }
}
