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
package io.fleak.zephflow.runner;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.lib.commands.eval.compiled.EvalContext;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Writer;
import java.lang.invoke.MethodHandles;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;

/** Keeps the optional java.compiler dependency out of the ordinary runner's class-loading path. */
final class InMemoryJavaCompiler {
  private InMemoryJavaCompiler() {}

  static DagProgram.Code compile(String source, Object[] constants)
      throws IOException, ReflectiveOperationException, URISyntaxException {
    var compiler = ToolProvider.getSystemJavaCompiler();
    if (compiler == null) throw new UnsupportedOperationException("No Java compiler");

    var input =
        new SimpleJavaFileObject(
            URI.create("memory:///GeneratedDag.java"), JavaFileObject.Kind.SOURCE) {
          @Override
          public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return source;
          }
        };
    byte[] bytecode;
    try (var files =
        compiler.getStandardFileManager(diagnostic -> {}, Locale.ROOT, StandardCharsets.UTF_8)) {
      // Only Core artifacts, whether individual modules or the worker's CLI shadow JAR.
      var classpath = new LinkedHashSet<Path>();
      for (Class<?> type : List.of(DagProgram.class, EvalContext.class, FleakData.class)) {
        classpath.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()));
      }
      files.setLocationFromPaths(StandardLocation.CLASS_PATH, classpath);
      files.setLocationFromPaths(StandardLocation.SOURCE_PATH, List.of());
      var output = new ClassOutput(files);
      var task =
          compiler.getTask(
              Writer.nullWriter(),
              output,
              diagnostic -> {},
              List.of("-proc:none", "-implicit:none", "-g:none"),
              null,
              List.of(input));
      if (!task.call()) throw new IllegalArgumentException("Generated Java rejected");
      bytecode = output.bytes.toByteArray();
    }
    var generated = MethodHandles.lookup().defineHiddenClass(bytecode, true).lookupClass();
    return generated
        .asSubclass(DagProgram.Code.class)
        .getDeclaredConstructor(Object[].class)
        .newInstance((Object) constants);
  }

  private static final class ClassOutput extends ForwardingJavaFileManager<JavaFileManager> {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    ClassOutput(JavaFileManager files) {
      super(files);
    }

    @Override
    public JavaFileObject getJavaFileForOutput(
        Location location, String className, JavaFileObject.Kind kind, FileObject sibling)
        throws IOException {
      if (kind != JavaFileObject.Kind.CLASS
          || !className.equals("io.fleak.zephflow.runner.GeneratedDag")) {
        throw new IOException("Unexpected compiler output");
      }
      return new SimpleJavaFileObject(URI.create("memory:///GeneratedDag.class"), kind) {
        @Override
        public OutputStream openOutputStream() {
          return bytes;
        }
      };
    }
  }
}
