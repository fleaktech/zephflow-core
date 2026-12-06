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

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Created by bolei on 9/19/24 */
public interface SecurityUtils {
  Pattern USER_INFO = Pattern.compile("(?<=://)[^/?#,()]*@");

  /**
   * Removes the user info from a URL. A URL that does not parse as one address, such as {@code
   * failover:(tcp://user:password@host:61616)}, loses the user info of each nested address, unless
   * that holds a ',', '(' or ')'.
   */
  static String withoutUserInfo(String url) {
    String authority;
    try {
      authority = new URI(url).getRawAuthority();
    } catch (URISyntaxException e) {
      return USER_INFO.matcher(url).replaceAll("");
    }
    if (authority == null) {
      return USER_INFO.matcher(url).replaceAll("");
    }
    int userInfoEnd = authority.lastIndexOf('@');
    if (userInfoEnd < 0) {
      return url;
    }
    return url.replaceFirst(
        Pattern.quote(authority), Matcher.quoteReplacement(authority.substring(userInfoEnd + 1)));
  }

  static boolean isUrlAllowed(String url) {
    return isUrlAllowed(url, address -> false);
  }

  /**
   * Like {@link #isUrlAllowed(String)}, but also admits the addresses {@code trustedAddress}
   * trusts.
   */
  static boolean isUrlAllowed(String url, Predicate<InetAddress> trustedAddress) {
    try {
      URI uri = new URI(url);
      String scheme = uri.getScheme();
      if (scheme == null
          || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
        return false;
      }
      String host = uri.getHost();
      if (host == null) {
        return false;
      }
      InetAddress[] addresses = InetAddress.getAllByName(host);
      return addresses.length > 0
          && Arrays.stream(addresses)
              .allMatch(address -> isPublic(address) || trustedAddress.test(address));
    } catch (Exception e) {
      return false;
    }
  }

  static boolean areAllPublic(InetAddress[] addresses) {
    return addresses.length > 0 && Arrays.stream(addresses).allMatch(SecurityUtils::isPublic);
  }

  static boolean isPublic(InetAddress address) {
    if (address.isAnyLocalAddress()
        || address.isLoopbackAddress()
        || address.isLinkLocalAddress()
        || address.isSiteLocalAddress()
        || address.isMulticastAddress()) {
      return false;
    }
    byte[] bytes = address.getAddress();
    return bytes.length == 4 ? isPublicIpv4(bytes) : isPublicIpv6(bytes);
  }

  private static boolean isPublicIpv4(byte[] bytes) {
    int first = bytes[0] & 0xff;
    int second = bytes[1] & 0xff;
    return !(first == 0
        || first == 127
        || first >= 224
        || first == 10
        || (first == 172 && (second & 0xf0) == 16)
        || (first == 192 && second == 168)
        || (first == 100 && (second & 0xc0) == 64)
        || (first == 169 && second == 254)
        || (first == 168 && second == 63 && (bytes[2] & 0xff) == 129 && bytes[3] == 16));
  }

  private static boolean isPublicIpv6(byte[] bytes) {
    boolean uniqueLocal = (bytes[0] & 0xfe) == 0xfc;
    boolean localUseNat64 =
        bytes[0] == 0
            && bytes[1] == 0x64
            && (bytes[2] & 0xff) == 0xff
            && (bytes[3] & 0xff) == 0x9b
            && bytes[4] == 0
            && bytes[5] == 1;
    if (uniqueLocal || localUseNat64) {
      return false;
    }
    return !embedsIpv4(bytes) || isPublicIpv4(Arrays.copyOfRange(bytes, 12, 16));
  }

  private static boolean embedsIpv4(byte[] bytes) {
    boolean zeroFrom4To10 = Arrays.equals(bytes, 4, 10, new byte[6], 0, 6);
    boolean zeroPrefix =
        zeroFrom4To10 && bytes[0] == 0 && bytes[1] == 0 && bytes[2] == 0 && bytes[3] == 0;
    boolean nat64Prefix =
        zeroFrom4To10
            && bytes[0] == 0
            && bytes[1] == 0x64
            && (bytes[2] & 0xff) == 0xff
            && (bytes[3] & 0xff) == 0x9b;
    boolean mapped = zeroPrefix && (bytes[10] & 0xff) == 0xff && (bytes[11] & 0xff) == 0xff;
    boolean compatible = zeroPrefix && bytes[10] == 0 && bytes[11] == 0;
    boolean nat64 = nat64Prefix && bytes[10] == 0 && bytes[11] == 0;
    return mapped || compatible || nat64;
  }
}
