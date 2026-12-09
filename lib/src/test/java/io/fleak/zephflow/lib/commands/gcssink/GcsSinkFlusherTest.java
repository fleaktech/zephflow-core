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
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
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
}
