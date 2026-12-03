/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.transformservice.launcher;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.io.ByteStreams;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.io.Files;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.kohsuke.args4j.CmdLineException;
import org.kohsuke.args4j.CmdLineParser;
import org.kohsuke.args4j.Option;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A utility that can be used to manage a Beam Transform Service.
 *
 * <p>Can be either used programatically or as an executable jar.
 */
@SuppressFBWarnings(
    value = "CT_CONSTRUCTOR_THROW",
    justification =
        "Pre-existing finding, not triaged yet."
            + " Making the class final or moving the throwing code"
            + " into a static factory method may fix it.")
public class TransformServiceLauncher {

  private static final Logger LOG = LoggerFactory.getLogger(TransformServiceLauncher.class);

  private static final String DEFAULT_PROJECT_NAME = "apache.beam.transform.service";

  private static final String COMMAND_POSSIBLE_VALUES = "\"up\", \"down\" and \"ps\"";

  private static Map<String, TransformServiceLauncher> launchers = new HashMap<>();

  private List<String> dockerComposeStartCommandPrefix = new ArrayList<>();

  private Map<String, String> environmentVariables = new HashMap<>();

  // Amount of time (in milliseconds) to wait till the Docker Compose starts up.
  private static final int DEFAULT_START_WAIT_TIME = 120000;
  // Maximum time (in milliseconds) to wait for a docker-compose command (such as 'up -d') to
  // complete before timing out.
  private static final long DEFAULT_COMMAND_WAIT_TIME = 300000;

  @VisibleForTesting
  interface ProcessStarter {
    Process start(ProcessBuilder processBuilder) throws IOException;
  }

  private final ProcessStarter processStarter;
  private final long commandWaitTimeMs;

  private TransformServiceLauncher(
      @Nullable String projectName, int port, @Nullable String pythonRequirementsFile)
      throws IOException {
    this(
        projectName,
        port,
        pythonRequirementsFile,
        ProcessBuilder::start,
        DEFAULT_COMMAND_WAIT_TIME);
  }

  @VisibleForTesting
  @SuppressWarnings("argument")
  TransformServiceLauncher(
      @Nullable String projectName,
      int port,
      @Nullable String pythonRequirementsFile,
      ProcessStarter processStarter,
      long commandWaitTimeMs)
      throws IOException {
    this.processStarter = processStarter;
    this.commandWaitTimeMs = commandWaitTimeMs;
    String tmpDirLocation = System.getProperty("java.io.tmpdir");
    // We use Docker Compose project name as the name of the temporary directory to isolate
    // different transform service instances that may be running in the same machine.
    Path tmpDirPath = Paths.get(tmpDirLocation, projectName);
    java.nio.file.Files.createDirectories(tmpDirPath);

    String tmpDir = tmpDirPath.toFile().getAbsolutePath();

    File dockerComposeFile = Paths.get(tmpDir, "docker-compose.yml").toFile();
    try (FileOutputStream fout = new FileOutputStream(dockerComposeFile)) {
      ByteStreams.copy(getClass().getResourceAsStream("/docker-compose.yml"), fout);
    }

    File envFile = Paths.get(tmpDir, ".env").toFile();
    try (FileOutputStream fout = new FileOutputStream(envFile)) {
      ByteStreams.copy(getClass().getResourceAsStream("/.env"), fout);
    }

    // Setting up the credentials directory.
    File credentialsDir = Paths.get(tmpDir, "credentials_dir").toFile();
    if (credentialsDir.exists()) {
      LOG.info("Reusing the existing credentials directory {}", credentialsDir.getAbsolutePath());
    } else {
      LOG.info(
          "Creating a temporary directory for storing credentials: {}",
          credentialsDir.getAbsolutePath());
      if (!credentialsDir.mkdir()) {
        throw new IOException(
            "Could not create a temporary directory for storing credentials: "
                + credentialsDir.getAbsolutePath());
      }

      LOG.info("Copying the Google Application Default Credentials file.");

      File applicationDefaultCredentialsFileCopied =
          Paths.get(credentialsDir.getAbsolutePath(), "application_default_credentials.json")
              .toFile();

      boolean isWindows =
          System.getProperty("os.name").toLowerCase(Locale.ENGLISH).contains("windows");
      String applicationDefaultFilePathSuffix =
          isWindows
              ? "\\gcloud\\application_default_credentials.json"
              : "/.config/gcloud/application_default_credentials.json";
      String applicationDefaultFilePath =
          System.getProperty("user.home") + applicationDefaultFilePathSuffix;

      File applicationDefaultCredentialsFile = Paths.get(applicationDefaultFilePath).toFile();
      if (applicationDefaultCredentialsFile.exists()) {
        Files.copy(applicationDefaultCredentialsFile, applicationDefaultCredentialsFileCopied);
      } else {
        LOG.error(
            "GCP credentials will not be available for the transform service since the Google "
                + "Cloud application default credentials file could not be found at the expected "
                + "location {}.",
            applicationDefaultFilePath);
      }
    }

    // Setting up the dependencies directory.
    File dependenciesDir = Paths.get(tmpDir, "dependencies_dir").toFile();
    Path updatedRequirementsFilePath = Paths.get(dependenciesDir.toString(), "requirements.txt");
    if (dependenciesDir.exists()) {
      LOG.info("Reusing the existing dependencies directory {}", dependenciesDir.getAbsolutePath());
    } else {
      LOG.info(
          "Creating a temporary directory for storing dependencies: {}",
          dependenciesDir.getAbsolutePath());
      if (!dependenciesDir.mkdir()) {
        throw new IOException(
            "Could not create a temporary directory for storing dependencies: "
                + dependenciesDir.getAbsolutePath());
      }

      // We create a requirements file with extra dependencies.
      // If there are no extra dependencies, we just provide an empty requirements file.
      File file = updatedRequirementsFilePath.toFile();
      if (!file.createNewFile()) {
        throw new IOException(
            "Could not create the new requirements file " + updatedRequirementsFilePath);
      }

      // Updating dependencies.
      if (pythonRequirementsFile != null) {
        Path requirementsFilePath = Paths.get(pythonRequirementsFile);
        List<String> updatedLines = new ArrayList<>();

        try (Stream<String> lines = java.nio.file.Files.lines(requirementsFilePath)) {
          lines.forEachOrdered(
              line -> {
                Path dependencyFilePath = Paths.get(line);
                if (java.nio.file.Files.exists(dependencyFilePath)) {
                  Path fileName = dependencyFilePath.getFileName();
                  if (fileName == null) {
                    throw new IllegalArgumentException(
                        "Could not determine the filename of the local artifact "
                            + dependencyFilePath);
                  }
                  try {
                    java.nio.file.Files.copy(
                        dependencyFilePath,
                        Paths.get(dependenciesDir.toString(), fileName.toString()));
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                  updatedLines.add(fileName.toString());
                } else {
                  updatedLines.add(line);
                }
              });
        }

        try (BufferedWriter writer =
            java.nio.file.Files.newBufferedWriter(file.toPath(), StandardCharsets.UTF_8)) {
          for (String line : updatedLines) {
            writer.write(line);
            writer.newLine();
          }
          writer.flush();
        }
      }
    }

    // Setting environment variables used by the docker-compose.yml file.
    environmentVariables.put("CREDENTIALS_VOLUME", credentialsDir.getAbsolutePath());
    environmentVariables.put("DEPENDENCIES_VOLUME", dependenciesDir.getAbsolutePath());
    environmentVariables.put("TRANSFORM_SERVICE_PORT", String.valueOf(port));

    Path updatedRequirementsFileName = updatedRequirementsFilePath.getFileName();
    if (updatedRequirementsFileName == null) {
      throw new IllegalArgumentException(
          "Could not determine the file name of the updated requirements file "
              + updatedRequirementsFilePath);
    }
    environmentVariables.put(
        "PYTHON_REQUIREMENTS_FILE_NAME", updatedRequirementsFileName.toString());

    // Building the Docker Compose command.
    dockerComposeStartCommandPrefix.add("docker-compose");
    dockerComposeStartCommandPrefix.add("-p");
    dockerComposeStartCommandPrefix.add(projectName);
    dockerComposeStartCommandPrefix.add("-f");
    dockerComposeStartCommandPrefix.add(dockerComposeFile.getAbsolutePath());
  }

  /**
   * Specifies the Beam version to get containers for the transform service.
   *
   * <p>Could be a release Beam version with containers in Docker Hub or an unreleased Beam version
   * for which containers are available locally.
   *
   * @param beamVersion a Beam version to get containers from.
   */
  public void setBeamVersion(String beamVersion) {
    environmentVariables.put("BEAM_VERSION", beamVersion);
  }

  /**
   * Initializes a client for managing transform service instances.
   *
   * @param projectName project name for the transform service.
   * @param port port exposed by the transform service.
   * @param pythonRequirementsFile a requirements file with extra dependencies for the Python
   *     expansion services.
   * @return an initialized client for managing the transform service.
   * @throws IOException
   */
  public static synchronized TransformServiceLauncher forProject(
      @Nullable String projectName, int port, @Nullable String pythonRequirementsFile)
      throws IOException {
    if (projectName == null || projectName.isEmpty()) {
      projectName = DEFAULT_PROJECT_NAME;
    }
    if (!launchers.containsKey(projectName)) {
      launchers.put(
          projectName, new TransformServiceLauncher(projectName, port, pythonRequirementsFile));
    }
    return launchers.get(projectName);
  }

  private @Nullable Integer runDockerComposeCommand(
      List<String> command, @Nullable File outputOverride, long timeoutMs) throws IOException {
    List<String> shellCommand = new ArrayList<>();
    shellCommand.addAll(dockerComposeStartCommandPrefix);
    shellCommand.addAll(command);
    System.out.println("Executing command: " + String.join(" ", command));
    ProcessBuilder processBuilder =
        new ProcessBuilder(shellCommand).redirectError(ProcessBuilder.Redirect.INHERIT);

    if (outputOverride != null) {
      processBuilder.redirectOutput(outputOverride);
    } else {
      processBuilder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
    }

    Map<String, String> env = processBuilder.environment();
    env.putAll(this.environmentVariables);

    Process process = processStarter.start(processBuilder);

    try {
      boolean finished = process.waitFor(timeoutMs, TimeUnit.MILLISECONDS);
      if (!finished) {
        process.destroyForcibly();
        try {
          if (!process.waitFor(5, TimeUnit.SECONDS)) {
            LOG.warn(
                "Timed out waiting for forcibly terminated docker-compose command '{}' to exit.",
                String.join(" ", command));
          }
        } catch (InterruptedException ignored) {
          Thread.currentThread().interrupt();
        }
        return null;
      }
      return process.exitValue();
    } catch (InterruptedException e) {
      process.destroyForcibly();
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  public synchronized void start() throws IOException, TimeoutException {
    @Nullable Integer exitCode =
        runDockerComposeCommand(ImmutableList.of("up", "-d"), null, commandWaitTimeMs);
    if (exitCode == null) {
      throw new TimeoutException(
          "Docker Compose command 'up -d' did not complete in "
              + commandWaitTimeMs / 1000
              + " seconds.");
    }
    if (exitCode != 0) {
      throw new IOException(
          "Docker Compose command 'up -d' failed with exit code " + exitCode + ".");
    }
  }

  public synchronized void shutdown() throws IOException {
    @Nullable Integer exitCode =
        runDockerComposeCommand(ImmutableList.of("down"), null, commandWaitTimeMs);
    if (exitCode == null) {
      LOG.warn(
          "Docker Compose command 'down' did not complete in {} seconds.",
          commandWaitTimeMs / 1000);
    } else if (exitCode != 0) {
      LOG.warn("Docker Compose command 'down' exited with code {}.", exitCode);
    }
  }

  public synchronized void status() throws IOException {
    @Nullable Integer exitCode =
        runDockerComposeCommand(ImmutableList.of("ps"), null, commandWaitTimeMs);
    if (exitCode == null) {
      LOG.warn(
          "Docker Compose command 'ps' did not complete in {} seconds.", commandWaitTimeMs / 1000);
    } else if (exitCode != 0) {
      LOG.warn("Docker Compose command 'ps' exited with code {}.", exitCode);
    }
  }

  public synchronized void waitTillUp(int timeout) throws IOException, TimeoutException {
    long effectiveTimeoutMs = timeout <= 0 ? DEFAULT_START_WAIT_TIME : timeout;

    long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(effectiveTimeoutMs);
    while (true) {
      long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
      if (remainingMs <= 0) {
        break;
      }

      String output = getStatus(remainingMs);
      if (output.contains("transform-service")) {
        // Transform service was started since we found matching logs.
        return;
      }

      remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
      if (remainingMs <= 0) {
        break;
      }

      try {
        // We are just waiting for a local process. No need for exponential backoff.
        this.wait(Math.min(1000L, remainingMs));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }

    throw new TimeoutException(
        "Transform Service did not start in " + effectiveTimeoutMs / 1000 + " seconds.");
  }

  private synchronized String getStatus(long timeoutMs) throws IOException {
    File outputOverride = File.createTempFile("output_override", null);
    try {
      @Nullable Integer exitCode =
          runDockerComposeCommand(ImmutableList.of("ps"), outputOverride, timeoutMs);
      if (exitCode == null) {
        LOG.warn("Docker Compose command 'ps' timed out after {} ms.", timeoutMs);
        return "";
      }
      if (exitCode != 0) {
        LOG.warn("Docker Compose command 'ps' exited with code {}.", exitCode);
        return "";
      }
      return String.join(
          " ", java.nio.file.Files.readAllLines(outputOverride.toPath(), StandardCharsets.UTF_8));
    } finally {
      if (!outputOverride.delete()) {
        outputOverride.deleteOnExit();
      }
    }
  }

  private static class ArgConfig {

    static final String PROJECT_NAME_ARG_NAME = "project_name";
    static final String COMMAND_ARG_NAME = "command";
    static final String PORT_ARG_NAME = "port";
    static final String BEAM_VERSION_ARG_NAME = "beam_version";

    static final String PYTHON_REQUIREMENTS_FILE_ARG_NAME = "python_requirements_file";

    @Option(name = "--" + PROJECT_NAME_ARG_NAME, usage = "Docker compose project name")
    private String projectName = "";

    @Option(name = "--" + COMMAND_ARG_NAME, usage = "Command to execute")
    private String command = "";

    @Option(name = "--" + PORT_ARG_NAME, usage = "Port for the transform service")
    private int port = -1;

    @Option(name = "--" + BEAM_VERSION_ARG_NAME, usage = "Beam version to use.")
    private String beamVersion = "";

    @Option(
        name = "--" + PYTHON_REQUIREMENTS_FILE_ARG_NAME,
        usage = "Extra Python packages in the form of an requirements file.")
    private String pythonRequirementsFile = "";
  }

  public static void main(String[] args) throws IOException, TimeoutException {

    ArgConfig config = new ArgConfig();
    CmdLineParser parser = new CmdLineParser(config);

    try {
      parser.parseArgument(args);
    } catch (CmdLineException e) {
      System.err.println(e.getMessage());
      System.err.println("Valid options are:");
      // print the list of available options
      parser.printUsage(System.err);
      System.err.println();

      return;
    }

    if (config.command.isEmpty()) {
      throw new IllegalArgumentException(
          "\""
              + ArgConfig.COMMAND_ARG_NAME
              + "\" argument must be specified, Valid values are "
              + COMMAND_POSSIBLE_VALUES);
    }
    if (config.beamVersion.isEmpty()) {
      throw new IllegalArgumentException(
          "\"" + ArgConfig.BEAM_VERSION_ARG_NAME + "\" argument must be specified.");
    }

    System.out.println("===================================================");
    System.out.println(
        "Starting the Beam Transform Service at "
            + (config.port < 0
                ? "the default port."
                : ("port " + Integer.toString(config.port) + ".")));
    System.out.println("===================================================");

    String pythonRequirementsFile =
        !config.pythonRequirementsFile.isEmpty() ? config.pythonRequirementsFile : null;

    TransformServiceLauncher service =
        TransformServiceLauncher.forProject(
            config.projectName, config.port, pythonRequirementsFile);
    if (!config.beamVersion.isEmpty()) {
      service.setBeamVersion(config.beamVersion);
    }

    if (config.command.equals("up")) {
      service.start();
      service.waitTillUp(-1);
    } else if (config.command.equals("down")) {
      service.shutdown();
    } else if (config.command.equals("ps")) {
      service.status();
    } else {
      throw new IllegalArgumentException(
          String.format("Unknown command \"%s\". Possible values are {}", config.command));
    }
  }
}
