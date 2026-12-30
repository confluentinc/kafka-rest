/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.kafkarest;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class RunClassScriptTest {

  private static final String EXIT_ON_OOM = "-XX:+ExitOnOutOfMemoryError";

  private static final Path REPO_ROOT = findRepoRoot();

  @TempDir Path tempDir;

  @Test
  public void defaultJvmOptions_exitOnOutOfMemory() throws Exception {
    List<String> args = runScript(null);

    assertTrue(args.contains(EXIT_ON_OOM), "default JVM options must exit on OOM: " + args);
  }

  @Test
  public void defaultJvmOptions_passExitOnOutOfMemoryExactlyOnce() throws Exception {
    List<String> args = runScript(null);

    assertEquals(
        1,
        args.stream().filter(EXIT_ON_OOM::equals).count(),
        "the flag must not be duplicated in the java command line: " + args);
  }

  @Test
  public void defaultJvmOptions_exitOnOutOfMemoryPrecedesMainClass() throws Exception {
    List<String> args = runScript(null);

    assertTrue(args.contains(EXIT_ON_OOM), "default JVM options must exit on OOM: " + args);
    assertTrue(
        args.indexOf(EXIT_ON_OOM) < args.indexOf("com.example.Main"),
        "JVM flags placed after the main class would be passed to the application: " + args);
  }

  @Test
  public void defaultJvmOptions_keepExistingPerformanceOptions() throws Exception {
    List<String> args = runScript(null);

    assertTrue(args.contains("-XX:+UseG1GC"), "G1 must stay enabled: " + args);
    assertTrue(args.contains("-XX:MaxGCPauseMillis=20"), "GC pause target must stay: " + args);
    assertTrue(args.contains("-Xmx256M"), "default heap must stay: " + args);
  }

  @Test
  public void openJ9DefaultJvmOptions_exitOnOutOfMemory() throws Exception {
    List<String> args = runScript(null, "Eclipse OpenJ9 VM");

    assertTrue(args.contains(EXIT_ON_OOM), "OpenJ9 defaults must exit on OOM: " + args);
    assertFalse(args.contains("-XX:+UseG1GC"), "the OpenJ9 branch must be used: " + args);
  }

  @Test
  public void customJvmOptions_replaceDefaults() throws Exception {
    List<String> args = runScript("-Dcustom=true");

    assertTrue(args.contains("-Dcustom=true"), "user options must be passed: " + args);
    assertFalse(
        args.contains(EXIT_ON_OOM), "user options replace the defaults, as before: " + args);
  }

  @Test
  public void serviceUnit_restartsOnFailure() throws Exception {
    List<String> restartLines = new ArrayList<>();
    for (String line :
        Files.readAllLines(REPO_ROOT.resolve("debian/confluent-kafka-rest.service"), UTF_8)) {
      if (line.startsWith("Restart=")) {
        restartLines.add(line.trim());
      }
    }

    assertEquals(
        Arrays.asList("Restart=on-failure"),
        restartLines,
        "the unit must restart the process after the JVM exits on OOM");
  }

  private List<String> runScript(String performanceOpts) throws IOException, InterruptedException {
    return runScript(performanceOpts, "OpenJDK 64-Bit Server VM");
  }

  private List<String> runScript(String performanceOpts, String vmName)
      throws IOException, InterruptedException {
    Path javaHome = tempDir.resolve("java-home");
    Path bin = Files.createDirectories(javaHome.resolve("bin"));
    Path fakeJava = bin.resolve("java");
    String script =
        "#!/bin/bash\n"
            + "if [ \"$1\" = \"-version\" ]; then echo \""
            + vmName
            + "\"; exit; fi\n"
            + "for a in \"$@\"; do echo \"$a\"; done\n";
    Files.write(fakeJava, script.getBytes(UTF_8));
    Files.setPosixFilePermissions(fakeJava, PosixFilePermissions.fromString("rwxr-xr-x"));

    ProcessBuilder builder =
        new ProcessBuilder(
                "bash",
                REPO_ROOT.resolve("bin/kafka-rest-run-class").toString(),
                "com.example.Main")
            .redirectErrorStream(true);
    Map<String, String> env = builder.environment();
    env.remove("KAFKAREST_JVM_PERFORMANCE_OPTS");
    env.remove("KAFKAREST_HEAP_OPTS");
    env.remove("KAFKAREST_OPTS");
    env.remove("LOG_DIR");
    env.put("JAVA_HOME", javaHome.toString());
    if (performanceOpts != null) {
      env.put("KAFKAREST_JVM_PERFORMANCE_OPTS", performanceOpts);
    }

    Process process = builder.start();
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (InputStream in = process.getInputStream()) {
      byte[] buffer = new byte[4096];
      int read;
      while ((read = in.read(buffer)) != -1) {
        output.write(buffer, 0, read);
      }
    }
    assertTrue(process.waitFor(30, TimeUnit.SECONDS), "script did not finish");
    String text = new String(output.toByteArray(), UTF_8);
    assertEquals(0, process.exitValue(), "script failed: " + text);

    List<String> lines = new ArrayList<>();
    Matcher matcher = Pattern.compile("[^\\r\\n]+").matcher(text);
    while (matcher.find()) {
      lines.add(matcher.group());
    }
    return lines;
  }

  private static Path findRepoRoot() {
    Path dir = Paths.get("").toAbsolutePath();
    while (dir != null && !Files.exists(dir.resolve("bin/kafka-rest-run-class"))) {
      dir = dir.getParent();
    }
    if (dir == null) {
      throw new IllegalStateException("bin/kafka-rest-run-class not found above the test cwd");
    }
    return dir;
  }
}
