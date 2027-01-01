#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# A simple launcher for the Apache Beam SQL Shell.
# This script uses Maven to download the shell and its dependencies, and caches their
# classpath. With --uber-jar, it builds and caches a self-contained JAR instead.
set -e # Exit immediately if a command exits with a non-zero status.

# --- Configuration ---
# Keep versions, cache filenames, and POM dependency/shading rules in sync with
# `sdks/python/apache_beam/cli/sql.py` (`beam sql`). The cache filenames are also used by
# `examples/notebooks/get-started/iceberg-cdc-quickstart.ipynb`.
DEFAULT_BEAM_VERSION="2.80.0"
MAIN_CLASS="org.apache.beam.sdk.extensions.sql.jdbc.BeamSqlLine"
# Directory to store cached classpaths and executable JAR files
CACHE_DIR="${HOME}/.beam/cache"

# Maven Wrapper Configuration
MAVEN_WRAPPER_VERSION="3.2.0"
MAVEN_VERSION="3.9.6"
MAVEN_WRAPPER_SCRIPT_URL="https://raw.githubusercontent.com/apache/maven-wrapper/refs/tags/maven-wrapper-${MAVEN_WRAPPER_VERSION}/maven-wrapper-distribution/src/resources/mvnw"
MAVEN_WRAPPER_JAR_URL="https://repo.maven.apache.org/maven2/org/apache/maven/wrapper/maven-wrapper/${MAVEN_WRAPPER_VERSION}/maven-wrapper-${MAVEN_WRAPPER_VERSION}.jar"
MAVEN_DISTRIBUTION_URL="https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/${MAVEN_VERSION}/apache-maven-${MAVEN_VERSION}-bin.zip"

# Maven Plugin Configuration
MAVEN_SHADE_PLUGIN_VERSION="3.5.1"
MAVEN_DEPENDENCY_PLUGIN_VERSION="3.8.1"
MAVEN_JAR_PLUGIN_VERSION="3.3.0"
ICEBERG_VERSION="${ICEBERG_VERSION:-1.12.0}"
BIGDATAOSS_GCS_CONNECTOR_VERSION="${BIGDATAOSS_GCS_CONNECTOR_VERSION:-4.0.4}"
APACHE_SNAPSHOT_REPOSITORY_URL="https://repository.apache.org/content/repositories/snapshots/"
mkdir -p "${CACHE_DIR}"

# Create a temporary directory for our Maven project.
WORK_DIR=$(mktemp -d)

# Ensure cleanup on script exit
cleanup() {
  if [ -n "${WORK_DIR}" ] && [ -d "${WORK_DIR}" ]; then
    rm -rf "${WORK_DIR}"
  fi
}
trap cleanup EXIT

# --- Helper Functions ---
# This function downloads the maven wrapper script and supporting files.
function setup_maven_wrapper() {
  local beam_dir="${HOME}/.beam"
  local maven_wrapper_dir="${beam_dir}/maven-wrapper"
  local mvnw_script="${maven_wrapper_dir}/mvnw"
  local wrapper_jar="${maven_wrapper_dir}/.mvn/wrapper/maven-wrapper.jar"
  local wrapper_props="${maven_wrapper_dir}/.mvn/wrapper/maven-wrapper.properties"

  # Check if Maven wrapper is already cached
  if [ -f "${mvnw_script}" ] && [ -f "${wrapper_jar}" ] && [ -f "${wrapper_props}" ]; then
    echo "🔧 Using cached Maven Wrapper from ${maven_wrapper_dir}"
    # Use the cached wrapper directly
    MAVEN_CMD="${mvnw_script}"
    return
  fi

  echo "🔧 Downloading Maven Wrapper for the first time..."
  mkdir -p "${maven_wrapper_dir}/.mvn/wrapper"

  # Create the properties file to specify a modern Maven version
  echo "distributionUrl=${MAVEN_DISTRIBUTION_URL}" > "${wrapper_props}"

  # Download the mvnw script and the wrapper JAR to cache directory
  curl -sSL -o "${mvnw_script}" "${MAVEN_WRAPPER_SCRIPT_URL}"
  curl -sSL -o "${wrapper_jar}" "${MAVEN_WRAPPER_JAR_URL}"

  # Make the wrapper script executable
  chmod +x "${mvnw_script}"

  echo "✅ Maven Wrapper cached in ${maven_wrapper_dir} for future use"
  # Use the cached wrapper directly
  MAVEN_CMD="${mvnw_script}"
}

# beam-sdks-java-extensions-sql-jdbc already bundles Conscrypt, native libraries included, and
# Bouncy Castle. Keep the other dependencies from adding other copies of them:
# - The shaded JAR would mix two Conscrypt versions, and the JVM aborts when Conscrypt's native
#   library finds classes from another version.
# - On a plain classpath, the bundled Bouncy Castle is unsigned, and Java refuses to load classes
#   from a signed Bouncy Castle JAR into the same packages.
BUNDLED_EXCLUSIONS="            <exclusions>
                <exclusion>
                    <groupId>org.conscrypt</groupId>
                    <artifactId>*</artifactId>
                </exclusion>
                <exclusion>
                    <groupId>org.bouncycastle</groupId>
                    <artifactId>*</artifactId>
                </exclusion>
            </exclusions>"

function add_beam_dependency() {
  local artifact_id="$1"
  cat >> "${POM_FILE}" << EOL
        <dependency>
            <groupId>org.apache.beam</groupId>
            <artifactId>${artifact_id}</artifactId>
            <version>\${beam.version}</version>
${BUNDLED_EXCLUSIONS}
        </dependency>
EOL
}

function add_dependency() {
  local group_id="$1"
  local artifact_id="$2"
  local version="$3"
  cat >> "${POM_FILE}" << EOL
        <dependency>
            <groupId>${group_id}</groupId>
            <artifactId>${artifact_id}</artifactId>
            <version>${version}</version>
${BUNDLED_EXCLUSIONS}
        </dependency>
EOL
}

function normalize_beam_version() {
  case "${BEAM_VERSION}" in
    *-[sS][nN][aA][pP][sS][hH][oO][tT])
      BEAM_VERSION="${BEAM_VERSION%-*}-SNAPSHOT"
      ;;
  esac
}

# Returns 0 if BEAM_VERSION (e.g. "2.80.0" or "2.80.0-SNAPSHOT") is >= $1.$2.$3.
function beam_version_at_least() {
  local min_major="$1" min_minor="$2" min_patch="$3"
  local re='^([0-9]+)\.([0-9]+)(\.([0-9]+))?'
  if [[ ! "${BEAM_VERSION}" =~ $re ]]; then
    return 1
  fi
  local major="${BASH_REMATCH[1]}"
  local minor="${BASH_REMATCH[2]}"
  local patch="${BASH_REMATCH[4]:-0}"
  if (( 10#${major} != min_major )); then
    (( 10#${major} > min_major ))
  elif (( 10#${minor} != min_minor )); then
    (( 10#${minor} > min_minor ))
  else
    (( 10#${patch} >= min_patch ))
  fi
}

function usage() {
  echo "Usage: $0 [--version <beam_version>] [--runner <runner_name>] [--io <io_connector>] [--uber-jar] [--list-versions] [--list-ios] [--list-runners] [--debug] [-h|--help]"
  echo ""
  echo "A self-contained launcher for the Apache Beam SQL Shell."
  echo ""
  echo "Options:"
  echo "  --version   Specify the Apache Beam version (default: ${DEFAULT_BEAM_VERSION})."
  echo "              SNAPSHOT versions are resolved from Apache's Maven snapshot repository."
  echo "  --runner    Specify the Beam runner to use (default: direct)."
  echo "              Supported runners:"
  echo "                direct    - DirectRunner (runs locally, good for development)"
  echo "                dataflow  - DataflowRunner (runs on Google Cloud Dataflow)"
  echo "  --io        Specify an IO connector to include. Can be used multiple times."
  echo "              Available connectors: amazon-web-services2, amqp, azure,"
  echo "              azure-cosmos, cassandra, cdap, clickhouse, csv, debezium, delta, elasticsearch,"
  echo "              google-ads, google-cloud-platform, hadoop-format, hbase, hcatalog, iceberg,"
  echo "              influxdb, jdbc, jms, json, kafka, kinesis, kudu, mongodb, mqtt, neo4j,"
  echo "              parquet, pulsar, rabbitmq, redis, singlestore, snowflake, solace, solr,"
  echo "              sparkreceiver, splunk, synthetic, thrift, tika, xml"
  echo "  --uber-jar  Build a self-contained JAR with all dependencies, like earlier versions."
  echo "  --list-versions      List all available Beam versions from Maven Central and exit."
  echo "  --list-ios           List all available IO connectors from Maven Central and exit."
  echo "  --list-runners       List all available runners and exit."
  echo "  --debug     Enable debug mode (sets bash -x flag)."
  echo "  -h, --help  Show this help message."
  exit 1
}

# This function fetches all available Beam versions from Maven Central.
function list_versions() {
  echo "🔎 Fetching the 10 most recent Apache Beam versions from Maven Central..."
  local metadata_url="https://repo1.maven.org/maven2/org/apache/beam/beam-sdks-java-core/maven-metadata.xml"

  if ! command -v curl &> /dev/null; then
    echo "❌ Error: 'curl' is required to fetch the version list." >&2
    return 1
  fi

  # Fetch, parse, filter, sort, and take the top 10.
  local versions
  versions=$(curl -sS "${metadata_url}" | \
    grep '<version>' | \
    sed 's/.*<version>\(.*\)<\/version>.*/\1/' | \
    grep -v 'SNAPSHOT' | \
    sort -rV | \
    head -n 10) # Limit to the first 10 lines

  if [ -z "${versions}" ]; then
    echo "❌ Could not retrieve versions. Please check your internet connection or the Maven Central status." >&2
    return 1
  fi

  echo "✅ 10 latest versions:"
  echo "${versions}"
}

# This function lists all available IO connectors by querying Maven Central.
function list_ios() {
  echo "🔎 Fetching available Apache Beam IO connectors from Maven Central..."
  local search_url="https://search.maven.org/solrsearch/select?q=g:org.apache.beam+AND+a:beam-sdks-java-io-*&rows=100&wt=json"

  if ! command -v curl &> /dev/null; then
    echo "❌ Error: 'curl' is required to fetch the IO connector list." >&2
    return 1
  fi

  # Fetch and parse the JSON response to extract IO connector names
  local ios
  ios=$(curl -sS "${search_url}" | \
    grep -o '"a":"beam-sdks-java-io-[^"]*"' | \
    sed 's/"a":"beam-sdks-java-io-\([^"]*\)"/\1/' | \
    grep -v -E '(tests?|expansion-service|parent|upgrade)' | \
    sort -u)

  if [ -z "${ios}" ]; then
    echo "❌ Could not retrieve IO connectors. Please check your internet connection or try again later." >&2
    echo "📋 Here are the known IO connectors (may not be complete):"
    echo "amazon-web-services2, amqp, azure, azure-cosmos, cassandra,"
    echo "cdap, clickhouse, csv, debezium, delta, elasticsearch, google-ads, google-cloud-platform,"
    echo "hadoop-format, hbase, hcatalog, iceberg, influxdb, jdbc, jms, json, kafka, kinesis,"
    echo "kudu, mongodb, mqtt, neo4j, parquet, pulsar, rabbitmq, redis, singlestore, snowflake,"
    echo "solace, solr, sparkreceiver, splunk, synthetic, thrift, tika, xml"
    return 1
  fi

  echo "✅ Available IO connectors:"
  echo "${ios}" | tr '\n' ' ' | fold -s -w 80 | sed 's/^/  /'
}

# This function lists all available runners by querying Maven Central.
function list_runners() {
  echo "🚀 Fetching available Apache Beam runners for version ${BEAM_VERSION} from Maven Central..."
  local search_url="https://search.maven.org/solrsearch/select?q=g:org.apache.beam+AND+a:beam-runners-*+AND+v:${BEAM_VERSION}&rows=100&wt=json"

  if ! command -v curl &> /dev/null; then
    echo "❌ Error: 'curl' is required to fetch the runner list." >&2
    return 1
  fi

  # Fetch and parse the JSON response to extract runner names
  local runners
  runners=$(curl -sS "${search_url}" | \
    grep -o '"a":"beam-runners-[^"]*"' | \
    sed 's/"a":"beam-runners-\([^"]*\)"/\1/' | \
    grep -v -E '(tests?|parent|core-construction|core-java|extensions|job-server|legacy-worker|windmill|examples|experimental|orchestrator|java-fn-execution|java-job-service|gcp-gcemd|gcp-gcsproxy|local-java-core|portability-java|prism-java|reference-java)' | \
    sort -u)

  if [ -z "${runners}" ]; then
    echo "❌ Could not retrieve runners for version ${BEAM_VERSION}. Please check your internet connection or try again later." >&2
    echo "📋 Here are the known runners for recent Beam versions (may not be complete):"
    echo ""
    echo "  direct           - DirectRunner (runs locally, good for development)"
    echo "  dataflow         - DataflowRunner (runs on Google Cloud Dataflow)"
    echo "  flink            - FlinkRunner (runs on Apache Flink)"
    echo "  spark            - SparkRunner (runs on Apache Spark)"
    echo "  jet              - JetRunner (runs on Hazelcast Jet)"
    echo ""
    echo "💡 Usage: ./beam-sql.sh --runner <runner_name>"
    echo "   Default: direct"
    echo "   Note: Only 'direct' and 'dataflow' are currently supported by this script."
    return 1
  fi

  echo "✅ Available runners for Beam ${BEAM_VERSION}:"
  echo ""

  # Process each runner and provide descriptions
  while IFS= read -r runner; do
    case "$runner" in
      "direct-java")
        echo "  direct           - DirectRunner"
        echo "                     Runs locally on your machine. Good for development and testing."
        ;;
      "google-cloud-dataflow-java")
        echo "  dataflow         - DataflowRunner"
        echo "                     Runs on Google Cloud Dataflow for production workloads."
        ;;
      flink-*)
        local version=$(echo "$runner" | sed 's/flink-//')
        echo "  flink-${version} - FlinkRunner (Flink ${version})"
        echo "                     Runs on Apache Flink ${version} clusters."
        ;;
      flink_*)
        local version=$(echo "$runner" | sed 's/flink_//')
        echo "  flink-${version} - FlinkRunner (Flink ${version})"
        echo "                     Runs on Apache Flink ${version} clusters."
        ;;
      "spark")
        echo "  spark            - SparkRunner"
        echo "                     Runs on Apache Spark clusters."
        ;;
      "spark-3")
        echo "  spark-3          - SparkRunner (Spark 3.x)"
        echo "                     Runs on Apache Spark 3.x clusters."
        ;;
      "jet")
        echo "  jet              - JetRunner"
        echo "                     Runs on Hazelcast Jet."
        ;;
      "apex")
        echo "  apex             - ApexRunner"
        echo "                     Runs on Apache Apex."
        ;;
      "gearpump")
        echo "  gearpump         - GearpumpRunner"
        echo "                     Runs on Apache Gearpump."
        ;;
      "prism")
        echo "  prism            - PrismRunner"
        echo "                     Local runner for testing portable pipelines."
        ;;
      "reference")
        echo "  reference        - ReferenceRunner"
        echo "                     Reference implementation for testing."
        ;;
      "portability")
        echo "  portability      - PortabilityRunner"
        echo "                     For portable pipeline execution."
        ;;
      *)
        # For any other runners, clean up the name and show it
        local clean_name=$(echo "$runner" | sed -e 's/-java$//' -e 's/^gcp-//' -e 's/^local-//')
        echo "  ${clean_name}    - ${runner}"
        ;;
    esac
  done <<< "$runners"

  echo ""
  echo "💡 Usage: ./beam-sql.sh --runner <runner_name>"
  echo "   Default: direct"
  echo "   Note: This script currently supports 'direct' and 'dataflow' runners."
  echo "         Other runners may require additional setup and dependencies."
}


# --- Argument Parsing ---
BEAM_VERSION="${DEFAULT_BEAM_VERSION}"
IO_CONNECTORS=()
BEAM_RUNNER="direct"
SQLLINE_ARGS=()
DEBUG_MODE=false
UBER_JAR=false

while [[ "$#" -gt 0 ]]; do
  case $1 in
    --version) BEAM_VERSION="$2"; normalize_beam_version; shift ;;
    --runner) BEAM_RUNNER=$(echo "$2" | tr '[:upper:]' '[:lower:]'); shift ;;
    --io) IO_CONNECTORS+=("$2"); shift ;;
    --uber-jar) UBER_JAR=true ;;
    --list-versions) list_versions; exit 0 ;;
    --list-ios) list_ios; exit 0 ;;
    --list-runners) list_runners; exit 0 ;;
    --debug) DEBUG_MODE=true ;;
    -h|--help) usage ;;
    *) SQLLINE_ARGS+=("$1") ;;
  esac
  shift
done

# Enable debug mode if requested
if [ "${DEBUG_MODE}" = true ]; then
  set -x
fi

# --- Prerequisite Check ---
# Java is always required.
if ! command -v java &> /dev/null; then
  echo "❌ Error: 'java' command not found. It is required to run the application." >&2
  exit 1
fi

# Curl is required for Maven wrapper setup.
if ! command -v curl &> /dev/null; then
  echo "❌ Error: 'curl' command not found. It is required to download the Maven wrapper." >&2
  exit 1
fi

setup_maven_wrapper

echo "🚀 Preparing Beam SQL Shell v${BEAM_VERSION}..."
echo "    Runner: ${BEAM_RUNNER}"
if [ ${#IO_CONNECTORS[@]} -gt 0 ]; then
  echo "    Including IOs: ${IO_CONNECTORS[*]}"
fi

# --- Dependency Resolution & Caching ---

# Create a unique key for the configuration to use in cache filenames.
sorted_ios_str=$(printf "%s\n" "${IO_CONNECTORS[@]}" | sort | tr '\n' '-' | sed 's/-$//')
CACHE_KEY="beam-${BEAM_VERSION}_runner-${BEAM_RUNNER}_ios-${sorted_ios_str}"
# Include effective connector versions, including defaults. Older cache entries
# cannot tell us which versions built them. Match the key used by `beam sql`.
dependency_key=""
for connector in iceberg delta; do
  if [[ " ${IO_CONNECTORS[*]} " != *" ${connector} "* ]]; then
    continue
  fi
  case "${connector}" in
    iceberg) version_var=ICEBERG_VERSION; dependency_name=iceberg ;;
    delta) version_var=BIGDATAOSS_GCS_CONNECTOR_VERSION; dependency_name=gcs ;;
  esac
  dependency_version=$(printf '%s' "${!version_var}" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
  if [[ ! "${dependency_version}" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ || "${dependency_version}" == *..* ]]; then
    echo "Error: invalid ${version_var}=${dependency_version}" >&2
    exit 2
  fi
  printf -v "${version_var}" '%s' "${dependency_version}"
  dependency_key="${dependency_key:+${dependency_key}+}${dependency_name}-${dependency_version}"
done
if [ -n "${dependency_key}" ]; then
  CACHE_KEY="${CACHE_KEY}_deps-${dependency_key}"
fi
# The self-contained JAR from --uber-jar. Earlier versions of this script always built it.
CACHE_FILE="${CACHE_DIR}/${CACHE_KEY}.jar"
# Otherwise, the classpath of the shell's JARs in Maven's local repository.
CLASSPATH_FILE="${CACHE_DIR}/${CACHE_KEY}.classpath"
DNSJAVA_JAR="${CACHE_DIR}/${CACHE_KEY}_dnsjava.jar"

# Whether the classpath is cached, and Maven's local repository still has all of its files.
function classpath_cached() {
  local entries entry
  [ -s "${CLASSPATH_FILE}" ] || return 1
  IFS=: read -r -a entries < "${CLASSPATH_FILE}"
  for entry in "${entries[@]}"; do
    [ -f "${entry}" ] || return 1
  done
}

if [ -f "${CACHE_FILE}" ]; then
  echo "✅ Found cached executable JAR. Skipping build."
  CP="${CACHE_FILE}"
elif [ "${UBER_JAR}" = false ] && classpath_cached; then
  echo "✅ Found cached classpath. Skipping dependency resolution."
  CP=$(cat "${CLASSPATH_FILE}")
else
  if [ "${UBER_JAR}" = true ]; then
    echo "🔎 No cache found. Building executable JAR (this might take a moment on first run)..."
  elif [ -f "${CLASSPATH_FILE}" ]; then
    echo "🔎 Some cached dependencies are gone from Maven's local repository. Resolving them again..."
  else
    echo "🔎 No cache found. Resolving dependencies (this might take a moment on first run)..."
  fi

  # --- Dynamic POM Generation ---
  POM_FILE="${WORK_DIR}/pom.xml"
  cat > "${POM_FILE}" << EOL
<project xmlns="http://maven.apache.org/POM/4.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>org.apache.beam</groupId>
    <artifactId>beam-sql-shell-runner</artifactId>
    <version>1.0</version>
    <dependencies>
EOL
# Add IO and Runner dependencies
  # IcebergIO moved from Hadoop 3.3.6 to 3.4.3 (and bigdataoss 4.x) in Beam 2.80.0.
  PIN_BIGDATAOSS_FOR_ICEBERG=false
  if beam_version_at_least 2 80 0; then
    PIN_BIGDATAOSS_FOR_ICEBERG=true
  fi
  ADDED_BIGDATAOSS=false
  for io in "${IO_CONNECTORS[@]}"; do
    add_beam_dependency "beam-sdks-java-io-${io}"
    case "${io}" in
      delta)
        add_beam_dependency "beam-sdks-java-extensions-sql-delta"
        ;;
      iceberg)
        add_beam_dependency "beam-sdks-java-extensions-sql-iceberg"
        add_dependency "org.apache.iceberg" "iceberg-aws" "${ICEBERG_VERSION}"
        add_dependency "org.apache.iceberg" "iceberg-aws-bundle" "${ICEBERG_VERSION}"
        add_dependency "org.apache.iceberg" "iceberg-gcp" "${ICEBERG_VERSION}"
        ;;
    esac
    if [[ "${io}" == "delta" || ("${io}" == "iceberg" && "${PIN_BIGDATAOSS_FOR_ICEBERG}" == "true") ]] && [ "${ADDED_BIGDATAOSS}" = false ]; then
      add_dependency "com.google.cloud.bigdataoss" "gcs-connector" "${BIGDATAOSS_GCS_CONNECTOR_VERSION}"
      add_dependency "com.google.cloud.bigdataoss" "util-hadoop" "${BIGDATAOSS_GCS_CONNECTOR_VERSION}"
      add_dependency "com.google.cloud.bigdataoss" "gcsio" "${BIGDATAOSS_GCS_CONNECTOR_VERSION}"
      add_dependency "com.google.cloud.bigdataoss" "util" "${BIGDATAOSS_GCS_CONNECTOR_VERSION}"
      ADDED_BIGDATAOSS=true
    fi
  done
  add_beam_dependency "beam-sdks-java-extensions-sql-jdbc"
  RUNNER_ARTIFACT=""
  case "${BEAM_RUNNER}" in
    dataflow) RUNNER_ARTIFACT="beam-runners-google-cloud-dataflow-java" ;;
    direct) ;;
    *) echo "❌ Error: Unsupported runner '${BEAM_RUNNER}'." >&2; exit 1 ;;
  esac
  if [ -n "${RUNNER_ARTIFACT}" ]; then
    add_beam_dependency "${RUNNER_ARTIFACT}"
  fi

# Complete the POM with the build sections for the maven-jar-plugin and the maven-shade-plugin
cat >> "${POM_FILE}" << EOL
    </dependencies>
    <repositories>
        <repository>
            <id>apache.snapshots</id>
            <url>${APACHE_SNAPSHOT_REPOSITORY_URL}</url>
            <releases>
                <enabled>false</enabled>
            </releases>
            <snapshots>
                <enabled>true</enabled>
                <updatePolicy>always</updatePolicy>
            </snapshots>
        </repository>
    </repositories>
    <properties>
      <beam.version>${BEAM_VERSION}</beam.version>
    </properties>
    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-jar-plugin</artifactId>
                <version>${MAVEN_JAR_PLUGIN_VERSION}</version>
                <configuration>
                    <archive>
                        <manifestEntries>
                            <Multi-Release>true</Multi-Release>
                        </manifestEntries>
                    </archive>
                </configuration>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>${MAVEN_SHADE_PLUGIN_VERSION}</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals>
                            <goal>shade</goal>
                        </goals>
                        <configuration>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                    <manifestEntries>
                                        <Multi-Release>true</Multi-Release>
                                    </manifestEntries>
                                </transformer>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ServicesResourceTransformer"/>
                            </transformers>
                            <filters>
                                <filter>
                                    <artifact>*:*</artifact>
                                    <excludes>
                                        <exclude>META-INF/*.SF</exclude>
                                        <exclude>META-INF/*.DSA</exclude>
                                        <exclude>META-INF/*.RSA</exclude>
                                    </excludes>
                                </filter>
                            </filters>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
EOL

  if [ "${UBER_JAR}" = true ]; then
    # Use `mvn package` to build the uber JAR.
    "${MAVEN_CMD}" -f "${POM_FILE}" -q --batch-mode package

    UBER_JAR_PATH="${WORK_DIR}/target/beam-sql-shell-runner-1.0.jar"

    # Check if build was successful before caching
    if [ ! -f "${UBER_JAR_PATH}" ]; then
      echo "❌ Maven build failed. The uber JAR was not created." >&2
      exit 1
    fi

    # Copy the newly built JAR to our cache directory.
    cp "${UBER_JAR_PATH}" "${CACHE_FILE}.$$"
    mv "${CACHE_FILE}.$$" "${CACHE_FILE}"
    CP="${CACHE_FILE}"
    echo "💾 JAR built and cached for future use."
  else
    # List the JARs that Maven downloaded, rather than copying them all into one JAR. Snapshots
    # are listed by their timestamped file names, which later downloads don't overwrite.
    #
    # The JDBC JAR of earlier Beam releases isn't Multi-Release. Its dnsjava registers a DNS
    # resolver provider that only exists in META-INF/versions, so on Java 18+ the JVM can't load
    # it, and every host lookup fails. A copy of the provider goes in a small Multi-Release JAR at
    # the end of the classpath, where it can only add classes that no other JAR has.
    DEPENDENCY_PLUGIN="org.apache.maven.plugins:maven-dependency-plugin:${MAVEN_DEPENDENCY_PLUGIN_VERSION}"
    "${MAVEN_CMD}" -f "${POM_FILE}" -q --batch-mode \
      -Daether.artifactResolver.snapshotNormalization=false \
      "${DEPENDENCY_PLUGIN}:build-classpath" -DincludeScope=runtime \
      -Dmdep.outputFile="${WORK_DIR}/classpath" \
      "${DEPENDENCY_PLUGIN}:unpack" \
      -Dartifact="org.apache.beam:beam-sdks-java-extensions-sql-jdbc:${BEAM_VERSION}" \
      -Dmdep.unpack.includes='META-INF/versions/*/org/xbill/**' \
      -DoutputDirectory="${WORK_DIR}/target/classes" \
      "org.apache.maven.plugins:maven-jar-plugin:${MAVEN_JAR_PLUGIN_VERSION}:jar"
    if [ ! -s "${WORK_DIR}/classpath" ]; then
      echo "❌ Maven didn't list the shell's dependencies." >&2
      exit 1
    fi
    cp "${WORK_DIR}/target/beam-sql-shell-runner-1.0.jar" "${DNSJAVA_JAR}.$$"
    mv "${DNSJAVA_JAR}.$$" "${DNSJAVA_JAR}"
    CP="$(cat "${WORK_DIR}/classpath"):${DNSJAVA_JAR}"
    printf '%s\n' "${CP}" > "${CLASSPATH_FILE}.$$"
    mv "${CLASSPATH_FILE}.$$" "${CLASSPATH_FILE}"
    echo "💾 Classpath cached for future use."
  fi
fi

# --- Launch Shell ---
echo "✅ Dependencies ready. Launching Beam SQL Shell..."
echo "----------------------------------------------------"

# The classpath can be too long for one command-line argument, so it goes in an argument file.
JAVA_ARGS_FILE="${WORK_DIR}/java-args"
printf -- '-cp "%s"\n' "$(printf '%s' "${CP}" | sed 's/[\\"]/\\&/g')" > "${JAVA_ARGS_FILE}"
java @"${JAVA_ARGS_FILE}" "${MAIN_CLASS}" "${SQLLINE_ARGS[@]}"

echo "----------------------------------------------------"
echo "👋 Exited Beam SQL Shell."
