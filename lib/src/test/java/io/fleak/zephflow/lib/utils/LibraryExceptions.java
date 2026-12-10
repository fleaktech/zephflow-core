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

import java.lang.reflect.InvocationTargetException;

/**
 * Builds an exception the way a client library would: constructed outside Fleak code, so error
 * texts treat its message as the library's own text.
 */
public final class LibraryExceptions {
  private LibraryExceptions() {}

  public static <T extends Throwable> T create(
      Class<T> type, Class<?>[] parameterTypes, Object... arguments) {
    try {
      return type.getConstructor(parameterTypes).newInstance(arguments);
    } catch (NoSuchMethodException
        | InstantiationException
        | IllegalAccessException
        | InvocationTargetException failure) {
      throw new IllegalArgumentException("Cannot construct " + type.getName(), failure);
    }
  }
}
