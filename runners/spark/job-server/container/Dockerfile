###############################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
###############################################################################

FROM eclipse-temurin:11
MAINTAINER "Apache Beam <dev@beam.apache.org>"

# Retry apt-get update/install with backoff to tolerate transient Ubuntu mirror outages.
RUN for attempt in 1 2 3 4 5; do \
      if apt-get update -o Acquire::Retries=3 -o Acquire::http::Timeout=30 \
        && DEBIAN_FRONTEND=noninteractive apt-get install -y -o Acquire::Retries=3 -o Acquire::http::Timeout=30 libltdl7; then \
        break; \
      fi; \
      if [ "${attempt}" -eq 5 ]; then \
        exit 1; \
      fi; \
      echo "apt-get failed (attempt ${attempt}/5); retrying in $((attempt * 15))s..." >&2; \
      sleep $((attempt * 15)); \
    done \
    && (keytool -list -keystore "${JAVA_HOME}/lib/security/cacerts" -storepass changeit \
      | grep -iE "emsign|emudhra" \
      | awk -F', ' '{print $1}' \
      | while IFS= read -r alias; do \
          keytool -delete -noprompt -alias "${alias}" -keystore "${JAVA_HOME}/lib/security/cacerts" -storepass changeit; \
        done)

ADD beam-runners-spark-job-server.jar /opt/apache/beam/jars/
ADD spark-job-server.sh /opt/apache/beam/

WORKDIR /opt/apache/beam

COPY target/LICENSE /opt/apache/beam/
COPY target/NOTICE /opt/apache/beam/

ENTRYPOINT ["./spark-job-server.sh"]
