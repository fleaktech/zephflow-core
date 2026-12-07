/**
 * Copyright 2025 Fleak Tech Inc.
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fleak.zephflow.lib.utils;

import static org.junit.jupiter.api.Assertions.*;

import java.net.InetAddress;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SecurityUtilsTest {

  @Disabled
  @Test
  @DisplayName("Test isUrlAllowed with allowed URLs")
  void testIsUrlAllowed_AllowedUrls() {
    assertTrue(SecurityUtils.isUrlAllowed("http://www.google.com"));
    assertTrue(SecurityUtils.isUrlAllowed("https://example.com"));
    assertTrue(SecurityUtils.isUrlAllowed("http://stackoverflow.com/questions"));
  }

  @Test
  @DisplayName("Test isUrlAllowed with disallowed URLs (private IPs)")
  void testIsUrlAllowed_DisallowedUrls_PrivateIPs() {
    assertFalse(SecurityUtils.isUrlAllowed("http://localhost"));
    assertFalse(SecurityUtils.isUrlAllowed("http://127.0.0.1"));
    assertFalse(SecurityUtils.isUrlAllowed("http://192.168.1.1"));
    assertFalse(SecurityUtils.isUrlAllowed("http://10.0.0.1"));
    assertFalse(SecurityUtils.isUrlAllowed("http://172.16.0.1"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://169.254.169.254/latest/meta-data",
        "http://169.254.170.2/",
        "http://[fe80::1]/",
        "http://[fd00:ec2::254]/",
        "http://[fc00::1]/",
        "http://100.64.0.1/",
        "http://100.127.255.254/",
        "http://[::ffff:169.254.169.254]/",
        "http://[::ffff:a9fe:a9fe]/",
        "http://[::a9fe:a9fe]/",
        "http://[64:ff9b::a9fe:a9fe]/",
        "http://2852039166/",
        "http://224.0.0.1/",
        "http://168.63.129.16/",
        "http://0.0.0.0/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[64:ff9b::a00:1]/",
      })
  void refusesNonPublicAddresses(String url) {
    assertFalse(SecurityUtils.isUrlAllowed(url));
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://8.8.8.8/", "https://[2606:4700:4700::1111]/"})
  void allowsPublicAddressLiterals(String url) {
    assertTrue(SecurityUtils.isUrlAllowed(url));
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://127.0.0.1:8080/", "http://[::1]/", "https://8.8.8.8/"})
  void allowsTrustedAndPublicAddresses(String url) {
    assertTrue(SecurityUtils.isUrlAllowed(url, InetAddress::isLoopbackAddress));
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://10.1.2.3/", "http://169.254.169.254/", "file:///tmp/logs"})
  void refusesNonPublicAddressesItDoesNotTrust(String url) {
    assertFalse(SecurityUtils.isUrlAllowed(url, InetAddress::isLoopbackAddress));
  }

  @Test
  @DisplayName("Test isUrlAllowed with invalid URLs")
  void testIsUrlAllowed_InvalidUrls() {
    assertFalse(SecurityUtils.isUrlAllowed("invalid-url"));
    assertFalse(SecurityUtils.isUrlAllowed("ftp://example.com"));
    assertFalse(SecurityUtils.isUrlAllowed("http://"));
    assertFalse(SecurityUtils.isUrlAllowed(""));
    assertFalse(SecurityUtils.isUrlAllowed(null));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "127.0.0.1",
        "10.0.0.1",
        "192.168.1.1",
        "172.16.0.1",
        "169.254.169.254",
        "100.64.0.1",
        "168.63.129.16",
        "0.1.2.3",
        "240.0.0.1",
        "fe80::1",
        "fc00::1",
        "::a9fe:a9fe",
        "64:ff9b::a9fe:a9fe",
        "64:ff9b:1::a9fe:a9fe",
        "64:ff9b:1:ffff::1",
        "ff02::1",
      })
  void isPublicRefusesNonPublicAddress(String literal) throws Exception {
    assertFalse(SecurityUtils.isPublic(InetAddress.getByName(literal)));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "8.8.8.8",
        "1.1.1.1",
        "93.184.216.34",
        "100.128.0.1",
        "172.32.0.1",
        "2606:4700:4700::1111",
        "64:ff9b::808:808"
      })
  void isPublicAllowsPublicAddress(String literal) throws Exception {
    assertTrue(SecurityUtils.isPublic(InetAddress.getByName(literal)));
  }

  @Test
  void areAllPublicRefusesWhenAnyAddressIsNonPublic() throws Exception {
    InetAddress[] addresses = {
      InetAddress.getByName("8.8.8.8"), InetAddress.getByName("169.254.169.254")
    };
    assertFalse(SecurityUtils.areAllPublic(addresses));
  }

  @Test
  void areAllPublicAllowsWhenEveryAddressIsPublic() throws Exception {
    InetAddress[] addresses = {
      InetAddress.getByName("8.8.8.8"), InetAddress.getByName("2606:4700:4700::1111")
    };
    assertTrue(SecurityUtils.areAllPublic(addresses));
  }

  @Test
  void areAllPublicRefusesEmptyResolution() {
    assertFalse(SecurityUtils.areAllPublic(new InetAddress[0]));
  }
}
