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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;

/**
 * The temporary files of one batch, in a directory of their own: a failed write leaves a partial
 * file its writer does not name, and retries on a full disk must not add up.
 */
@Slf4j
public record BatchTempFiles(Path directory, List<File> files) implements AutoCloseable {

  public static <T> BatchTempFiles write(BlobFileWriter<T> writer, List<T> records, Path parent)
      throws Exception {
    // A cleaner of the system's temporary files may have removed it since the sink started
    Files.createDirectories(parent);
    Path directory = Files.createTempDirectory(parent, "batch-");
    try {
      return new BatchTempFiles(directory, writer.writeToTempFiles(records, directory));
    } catch (Exception | Error failure) {
      delete(directory);
      throw failure;
    }
  }

  @Override
  public void close() {
    delete(directory);
  }

  private static void delete(Path directory) {
    try {
      FileUtils.deleteDirectory(directory.toFile());
    } catch (IOException | RuntimeException failure) {
      // The failure names the full path, which a bounded run must not log
      log.warn(
          "Failed to delete temporary files in {}: {}",
          directory.getFileName(),
          failure.getClass().getSimpleName());
    }
  }
}
