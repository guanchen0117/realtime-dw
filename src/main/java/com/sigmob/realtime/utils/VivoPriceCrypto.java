package com.sigmob.realtime.utils;

import org.apache.commons.codec.binary.Base64;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.UnsupportedEncodingException;
import java.nio.ByteBuffer;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SignatureException;

/**
 * vivo价格解密
 *
 * @author tun.zhou @Date 2022/9/19 11:11 @Description
 */
public class VivoPriceCrypto {

    private static String ENCODE_FROAMT = "US-ASCII";
    private static String SECRET_FORMAT = "HmacSHA1";


    private static Mac createMac() {
        try {
            return Mac.getInstance(SECRET_FORMAT);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * {@code signature = hmac(integrityKey, payload || initVector)}
     */
    private static int hmacSignature(byte[] workBytes, SecretKeySpec initSecretKey) {
        try {
            Mac integrityHmac = createMac();
            integrityHmac.init(initSecretKey);
            // payload || initVector
            integrityHmac.update(workBytes, 16, 8);

            integrityHmac.update(workBytes, 0, 16); // hmac
            byte[] bytes = integrityHmac.doFinal();
            // get first 4 byte for signature
            return ByteBuffer.wrap(bytes).getInt();
        } catch (InvalidKeyException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void xorPayloadToHmacPad(byte[] pad, byte[] workBytes) {
        for (int i = 0; i < 8; ++i) {
            workBytes[16 + i] ^= pad[i];
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(urlSafeDecode("AACnojEyBvsAAAFd0Cr1H0h5--oQ1vFKUpVerg","c546946f87ee40578d32155d86bc3f21","780f1b12d777424bb4818d43060606b1"));
        System.out.println(urlSafeDecode("AACnlNbLZTAAAAFd0CoVF18Sq4_W8Vc6YEAnWw","c546946f87ee40578d32155d86bc3f21","780f1b12d777424bb4818d43060606b1"));
        System.out.println(urlSafeDecode("AACngidzJvAAAAFd0CjbmjEZG8p-cQX3Bivejg","c546946f87ee40578d32155d86bc3f21","780f1b12d777424bb4818d43060606b1"));
        System.out.println(urlSafeDecode("AACnZjHF6_AAAAFd0CcGgXlvO9SiDZdE4WFjxQ",
                "c546946f87ee40578d32155d86bc3f21",
                "780f1b12d777424bb4818d43060606b1"));
    }

    public static double urlSafeDecode(String priceCipher, String encSecret, String initSecret)
            throws SignatureException {
        String unsafeStr = priceCipher.replaceAll("-", "+").replaceAll("_", "/");
        int mod = unsafeStr.length() % 4;
        if (mod != 0) {
            unsafeStr += "====".substring(mod);
        }
        return decode(unsafeStr, encSecret, initSecret);
    }

    public static double decode(String priceCipher, String encSecret, String initSecret)
            throws SignatureException {
        SecretKeySpec encSecretKey = null;
        SecretKeySpec initSecretKey = null;
        try {
            encSecretKey = new SecretKeySpec(encSecret.getBytes(ENCODE_FROAMT), SECRET_FORMAT);
            initSecretKey = new SecretKeySpec(initSecret.getBytes(ENCODE_FROAMT), SECRET_FORMAT);
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        }
        byte[] priceCipherByte =
                Base64.decodeBase64(priceCipher.getBytes()); // Base64.decode(priceCipher);
        byte[] workBytes = priceCipherByte.clone();
        ByteBuffer workBuffer = ByteBuffer.wrap(workBytes);

        byte[] iv = new byte[16];
        workBuffer.get(iv);
//        pad = hmac(e_key, iv);
        Mac encryptionHmac = createMac();
        encryptionHmac.reset();
        byte[] pad = new byte[23];
        try {
            encryptionHmac.init(encSecretKey);
            encryptionHmac.update(iv);
            encryptionHmac.doFinal(pad, 0);
        } catch (Exception e) {
            e.printStackTrace();
        }
//         enc_price = pad <xor> price
        xorPayloadToHmacPad(pad, workBytes);
//         signature = hmac(i_key, price || iv) // first 4 bytes
        int confirmationSignature = hmacSignature(workBytes, initSecretKey);
        int integritySignature = workBuffer.getInt(24);
        workBuffer.putInt(24, confirmationSignature);

        if (confirmationSignature != integritySignature) {
            throw new SignatureException(
                    "Signature mismatch: "
                            + Integer.toHexString(confirmationSignature)
                            + " vs "
                            + Integer.toHexString(integritySignature));
        }
        return workBuffer.getLong(16) / (double) 1000000;
    }
}
