/**
 * 
 */
package com.sigmob.realtime.utils;

/**
 * @author happyelements
 *
 */
public interface Crypto {
	
	/**
	 * 将明文字符串进行加密
	 * @param key 加密的key
	 * @param plaintext 明文
	 * @return
	 */
	public String encrypt(String key, String plaintext);

	/**
	 * 将明文字符串进行解密
	 * @param key 加密的key
	 * @param ciphertext 密文
	 * @return
	 */
	public String decrypt(String key, String ciphertext);

	public String decrypt(String key, byte[] cipher);


	public String encryptWithUrlSafe(String key, String plaintext);
	
}
