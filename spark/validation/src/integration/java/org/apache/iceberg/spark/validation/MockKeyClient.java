/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.validation;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.iceberg.encryption.Ciphers;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.util.ByteBuffers;

/** A key management client that knows a single master key named {@code master}. */
public class MockKeyClient implements KeyManagementClient {
  private static final String KEY_ID = "master";
  private static final byte[] KEY = "0123456789012345".getBytes(StandardCharsets.UTF_8);

  @Override
  public void initialize(Map<String, String> properties) {}

  @Override
  public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
    checkKey(wrappingKeyId);
    byte[] plain = ByteBuffers.toByteArray(key);
    return ByteBuffer.wrap(new Ciphers.AesGcmEncryptor(KEY).encrypt(plain, null));
  }

  @Override
  public ByteBuffer unwrapKey(ByteBuffer wrappedKey, String wrappingKeyId) {
    checkKey(wrappingKeyId);
    byte[] encrypted = ByteBuffers.toByteArray(wrappedKey);
    return ByteBuffer.wrap(new Ciphers.AesGcmDecryptor(KEY).decrypt(encrypted, null));
  }

  private static void checkKey(String keyId) {
    if (!KEY_ID.equals(keyId)) {
      throw new IllegalArgumentException("Unknown master key: " + keyId);
    }
  }
}
