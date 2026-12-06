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
package com.databricks.sdk.core;

import com.databricks.sdk.core.utils.Environment;
import java.io.File;

/**
 * A {@link DatabricksConfig} that also works in a process without a {@code PATH} variable. The SDK
 * splits {@code PATH} without checking that it is set, in {@link DatabricksConfig#resolve()} and
 * when {@link UserAgent} first looks at the environment, and a Grid worker starts an operation with
 * an environment that holds no {@code PATH}. This class lives in the SDK's package because the
 * method and the field that take the environment are not public.
 */
public class PathOptionalDatabricksConfig extends DatabricksConfig {

  @Override
  public synchronized DatabricksConfig resolve() {
    String path = System.getenv("PATH");
    Environment environment =
        new Environment(
            System.getenv(),
            path == null ? new String[0] : path.split(File.pathSeparator),
            System.getProperty("os.name"));
    synchronized (UserAgent.class) {
      if (UserAgent.env == null) {
        UserAgent.env = environment;
      }
    }
    return resolve(environment);
  }
}
