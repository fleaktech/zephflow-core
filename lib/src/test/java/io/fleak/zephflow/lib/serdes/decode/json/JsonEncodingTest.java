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
package io.fleak.zephflow.lib.serdes.decode.json;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.Charset;
import java.nio.charset.MalformedInputException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class JsonEncodingTest {
  private static final List<String> TRANSCODED =
      List.of("UTF-16LE", "UTF-16BE", "UTF-32LE", "UTF-32BE");

  static Stream<Arguments> malformedReads() {
    return TRANSCODED.stream()
        .flatMap(
            encoding -> Stream.of(false, true).map(buffered -> Arguments.of(encoding, buffered)));
  }

  static Stream<Arguments> validReads() {
    return Stream.concat(Stream.of("UTF-8"), TRANSCODED.stream())
        .flatMap(
            encoding ->
                Stream.of(false, true)
                    .flatMap(
                        bom ->
                            Stream.of(false, true)
                                .map(buffered -> Arguments.of(encoding, bom, buffered))));
  }

  @ParameterizedTest
  @MethodSource("malformedReads")
  void everyReadAfterMalformedEncodingRepeatsTheFirstFailure(String encoding, boolean buffered)
      throws Exception {
    byte[] bytes = malformed(encoding);
    try (InputStream stream = JsonEncoding.strictUtf8(new ByteArrayInputStream(bytes))) {
      IOException first = readToFailure(stream, buffered, bytes.length);
      assertInstanceOf(MalformedInputException.class, first);
      byte[] target = new byte[8192];
      for (int repeat = 0; repeat < 2; repeat++) {
        assertSame(first, assertThrows(IOException.class, stream::read));
        assertSame(first, assertThrows(IOException.class, () -> stream.read(target)));
        assertSame(first, assertThrows(IOException.class, () -> stream.read(target, 3, 17)));
        assertSame(first, assertThrows(IOException.class, () -> stream.read(target, 3, 0)));
      }
    }
  }

  @ParameterizedTest
  @MethodSource("validReads")
  void preservesValidTextAndClosesItsSource(String encoding, boolean bom, boolean buffered)
      throws Exception {
    String text = "{\"value\":\"Aé日😀\"}\n";
    String original = (bom ? "\uFEFF" : "") + text;
    var source = new TrackedInput(original.getBytes(Charset.forName(encoding)));
    try (InputStream stream = JsonEncoding.strictUtf8(source)) {
      byte[] buffer = new byte[17];
      assertEquals(0, stream.read(buffer, 2, 0));
      assertThrows(IndexOutOfBoundsException.class, () -> stream.read(buffer, -1, 2));
      var actual = new ByteArrayOutputStream();
      int read;
      while ((read = buffered ? stream.read(buffer) : stream.read()) != -1) {
        if (buffered) {
          assertTrue(read > 0);
          actual.write(buffer, 0, read);
        } else {
          actual.write(read);
        }
      }
      String expected = encoding.startsWith("UTF-32") ? text : original;
      assertArrayEquals(expected.getBytes(StandardCharsets.UTF_8), actual.toByteArray());
      assertEquals(-1, stream.read());
    }
    assertTrue(source.closed);
  }

  @Test
  void closesItsSourceAfterMalformedEncoding() throws Exception {
    byte[] bytes = malformed("UTF-16LE");
    var source = new TrackedInput(bytes);
    try (InputStream stream = JsonEncoding.strictUtf8(source)) {
      assertInstanceOf(MalformedInputException.class, readToFailure(stream, true, bytes.length));
    }
    assertTrue(source.closed);
  }

  private static IOException readToFailure(InputStream stream, boolean buffered, int sourceLength) {
    byte[] target = new byte[8192];
    int delivered = 0;
    while (delivered <= sourceLength) {
      try {
        int read = buffered ? stream.read(target) : stream.read();
        if (read == -1) fail("Malformed encoding reached EOF without a failure");
        if (buffered) assertTrue(read > 0);
        delivered += buffered ? read : 1;
      } catch (IOException failure) {
        return failure;
      }
    }
    throw new AssertionError("Malformed encoding kept returning data without a failure");
  }

  private static byte[] malformed(String encoding) {
    Charset charset = Charset.forName(encoding);
    ByteOrder order = encoding.endsWith("LE") ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN;
    byte[] invalid =
        encoding.startsWith("UTF-16")
            ? ByteBuffer.allocate(2).order(order).putShort((short) 0xD800).array()
            : ByteBuffer.allocate(4).order(order).putInt(0x110000).array();
    var bytes = new ByteArrayOutputStream();
    bytes.writeBytes(("\uFEFF" + "ab".repeat(9000)).getBytes(charset));
    bytes.writeBytes(invalid);
    bytes.writeBytes("tail".getBytes(charset));
    return bytes.toByteArray();
  }

  private static final class TrackedInput extends ByteArrayInputStream {
    private boolean closed;

    private TrackedInput(byte[] bytes) {
      super(bytes);
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}
