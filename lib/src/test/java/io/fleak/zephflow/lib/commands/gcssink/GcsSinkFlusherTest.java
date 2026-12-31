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
package io.fleak.zephflow.lib.commands.gcssink;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GcsSinkFlusherTest {

  @Test
  void flushNowThrowsWhenTheUploadFails() {
    Storage storage = mock(Storage.class);
    StorageException unavailable = new StorageException(503, "Service Unavailable");
    when(storage.create(any(BlobInfo.class), any(byte[].class))).thenThrow(unavailable);
    GcsSinkFlusher flusher = new GcsSinkFlusher(storage, "bucket", "prefix/");
    SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(
        new RecordFleakData(Map.of("d", new StringPrimitiveFleakData("v"))),
        new GcsOutboundMessage("{\"d\":\"v\"}"));

    DestinationFailureException failure =
        assertThrows(DestinationFailureException.class, () -> flusher.flushNow(events, Map.of()));

    assertSame(unavailable, failure.getCause());
  }

  private static final StorageException FORBIDDEN =
      new StorageException(
          403,
          "collector@project.iam.gserviceaccount.com does not have storage.objects.create access"
              + " to the Google Cloud Storage object collector-bucket/prefix/2026/12/09.jsonl at"
              + " https://storage.collector.internal.example");

  private static SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> oneEvent() {
    SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(
        new RecordFleakData(Map.of("d", new StringPrimitiveFleakData("v"))),
        new GcsOutboundMessage("{\"d\":\"v\"}"));
    return events;
  }

  @Test
  void flushNowNamesTheStatusInsteadOfTheGcsMessage() {
    Storage storage = mock(Storage.class);
    when(storage.create(any(BlobInfo.class), any(byte[].class))).thenThrow(FORBIDDEN);
    GcsSinkFlusher flusher = new GcsSinkFlusher(storage, "collector-bucket", "prefix/");

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(oneEvent(), Map.of()));

    assertEquals("GCS upload failed (HTTP 403)", failure.getMessage());
  }

  @Test
  void flushReportsTheStatusInsteadOfTheGcsMessage() throws Exception {
    Storage storage = mock(Storage.class);
    when(storage.create(any(BlobInfo.class), any(byte[].class))).thenThrow(FORBIDDEN);
    GcsSinkFlusher flusher = new GcsSinkFlusher(storage, "collector-bucket", "prefix/");

    SimpleSinkCommand.FlushResult result = flusher.flush(oneEvent(), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(
                    new RecordFleakData(Map.of("d", new StringPrimitiveFleakData("v"))),
                    "GCS upload failed (HTTP 403)"))),
        result);
  }

  @Test
  void anUploadFailureNamesTheGcsReasonAsItsCode() {
    Storage storage = mock(Storage.class);
    when(storage.create(any(BlobInfo.class), any(byte[].class)))
        .thenThrow(
            new StorageException(
                403,
                "collector@project.iam.gserviceaccount.com does not have storage.objects.create"
                    + " access to collector-bucket/prefix/2026/12/09.jsonl",
                "forbidden",
                null));
    GcsSinkFlusher flusher = new GcsSinkFlusher(storage, "collector-bucket", "prefix/");

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(oneEvent(), Map.of()));

    assertEquals("GCS upload failed (forbidden, HTTP 403)", failure.getMessage());
  }
}
