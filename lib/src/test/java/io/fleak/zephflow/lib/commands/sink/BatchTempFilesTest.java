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
package io.fleak.zephflow.lib.commands.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mockStatic;

import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

class BatchTempFilesTest {

  @Test
  void filesThatCannotBeDeletedAreLoggedWithoutTheirPath(@TempDir Path parent) {
    Path directory = parent.resolve("batch-1");
    try (BoundedLogCapture logs = new BoundedLogCapture(BatchTempFiles.class);
        MockedStatic<FileUtils> files = mockStatic(FileUtils.class)) {
      files
          .when(() -> FileUtils.deleteDirectory(directory.toFile()))
          .thenThrow(new AccessDeniedException(directory.toString()));

      new BatchTempFiles(directory, List.of()).close();

      assertEquals(
          List.of("Failed to delete temporary files in batch-1: AccessDeniedException"),
          logs.linesContaining("batch-1"));
    }
  }
}
