/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.mongodb;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;

import java.security.NoSuchAlgorithmException;
import javax.net.ssl.SSLContext;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test on the MongoDbIO SSLUtils. */
@RunWith(JUnit4.class)
public class SSLUtilsTest {
  @Test
  public void testIgnoreSSLCertificateDoesNotOverrideDefaultSSLContext()
      throws NoSuchAlgorithmException {
    SSLContext defaultBefore = SSLContext.getDefault();
    SSLContext ctx = SSLUtils.ignoreSSLCertificate();
    assertNotNull(ctx);
    assertNotNull(ctx.getSocketFactory());
    assertNotSame(defaultBefore, ctx);
    assertSame(defaultBefore, SSLContext.getDefault());
  }
}
