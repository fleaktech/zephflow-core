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
import java.net.UnknownHostException;
import java.net.spi.InetAddressResolver;
import java.net.spi.InetAddressResolverProvider;
import java.util.stream.Stream;

/**
 * Resolves {@link #IPV6_FIRST_HOST} to the IPv6 loopback first and the IPv4 loopback second, so a
 * test server bound to 127.0.0.1 only is the host's second address, and {@link #CERTIFICATE_HOST},
 * the name in the Splunk HEC test certificate, to 127.0.0.1. Every other name goes to the built-in
 * resolver.
 */
public class TestHostsResolverProvider extends InetAddressResolverProvider {

  public static final String IPV6_FIRST_HOST = "ipv6-first.multi-address.test";
  public static final String CERTIFICATE_HOST = "splunk-hec.invalid";

  private static final byte[] IPV6_LOOPBACK = new byte[16];
  private static final byte[] IPV4_LOOPBACK = {127, 0, 0, 1};

  static {
    IPV6_LOOPBACK[15] = 1;
  }

  @Override
  public InetAddressResolver get(Configuration configuration) {
    InetAddressResolver builtin = configuration.builtinResolver();
    return new InetAddressResolver() {
      @Override
      public Stream<InetAddress> lookupByName(String host, LookupPolicy lookupPolicy)
          throws UnknownHostException {
        return switch (host) {
          case IPV6_FIRST_HOST ->
              Stream.of(
                  InetAddress.getByAddress(host, IPV6_LOOPBACK),
                  InetAddress.getByAddress(host, IPV4_LOOPBACK));
          case CERTIFICATE_HOST -> Stream.of(InetAddress.getByAddress(host, IPV4_LOOPBACK));
          default -> builtin.lookupByName(host, lookupPolicy);
        };
      }

      @Override
      public String lookupByAddress(byte[] address) throws UnknownHostException {
        return builtin.lookupByAddress(address);
      }
    };
  }

  @Override
  public String name() {
    return "test-hosts";
  }
}
