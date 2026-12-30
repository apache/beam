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

# Downstream consumers parse the `# BEGIN: <NAME>` / `# END: <NAME>` marker
# blocks below to generate similar Dockerfiles with staged or offline inputs
# while keeping the rest of this Dockerfile in sync. The markers are
# load-bearing; preserve their exact names, order, and boundaries when editing.

ARG py_version
ARG BASE_IMAGE=python:${py_version}-trixie
FROM ${BASE_IMAGE} AS beam
LABEL Author "Apache Beam <dev@beam.apache.org>"
ARG TARGETOS
ARG TARGETARCH

COPY target/base_image_requirements.txt /tmp/base_image_requirements.txt
COPY target/license_scripts/upgrade_bundled_pip.py /tmp/upgrade_bundled_pip.py
COPY target/launcher/${TARGETOS}_${TARGETARCH}/boot target/LICENSE target/NOTICE target/LICENSE.python /opt/apache/beam/

ENV CLOUDSDK_CORE_DISABLE_PROMPTS yes
ENV PATH $PATH:/usr/local/gcloud/google-cloud-sdk/bin

RUN  \
    # Install native bindings required for dependencies.
    apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y \
       # Required by python-snappy
       libsnappy-dev \
       # Required by pyyaml (for c bindings)
       libyaml-dev \
       # This is used to speed up the re-installation of the sdk.
       ccache \
       # Required for using Beam Python SDK on ARM machines.
       libgeos-dev \
       && \
    rm -rf /var/lib/apt/lists/*

# Load-bearing marker block: downstream Dockerfile generators replace this
# section to install Python dependencies, NLTK corpora, and the Google Cloud SDK
# from staged or offline inputs.
# BEGIN: INSTALL_PYTHON_DEPS_AND_GCLOUD
RUN --mount=type=bind,source=target/container_scripts,target=/tmp/container_scripts \
    --mount=type=cache,target=/root/.cache/pip,sharing=locked \
    PIP_NO_CACHE_DIR=0 \
    PIP_EXTRA_INDEX_URL=https://download.pytorch.org/whl/cpu \
    bash /tmp/container_scripts/install_python_deps.sh && \
    bash /tmp/container_scripts/install_gcloud_sdk.sh
# END: INSTALL_PYTHON_DEPS_AND_GCLOUD

# Check that the protobuf upb(also called micro protobuf) is used.
RUN python3 -c "from google.protobuf.internal import api_implementation; assert api_implementation._implementation_type == 'upb'; print ('Verified fast protobuf used.')"

# Configure ccache prior to installing Beam SDK. This speeds up wheels compilation when installing the SDK from sources.
RUN ln -s /usr/bin/ccache /usr/local/bin/gcc && \
    # These parameters are needed as pip compiles artifacts in random temporary directories.
    ccache --set-config=sloppiness=file_macro && ccache --set-config=hash_dir=false

# Load-bearing marker block: downstream Dockerfile generators replace this
# section to install Apache Beam from a staged distribution (e.g., a prebuilt
# wheel) instead of the source tarball.
# BEGIN: INSTALL_BEAM_SDK
COPY target/apache-beam.tar.gz /opt/apache/beam/tars/
RUN --mount=type=bind,source=target/container_scripts,target=/tmp/container_scripts \
    bash /tmp/container_scripts/install_beam_sdk.sh /opt/apache/beam/tars/apache-beam.tar.gz
# END: INSTALL_BEAM_SDK

# Load-bearing marker block: downstream Dockerfile generators replace this
# section to upgrade bundled ensurepip wheels using pinned or staged packages.
# BEGIN: UPGRADE_ENSUREPIP
RUN --mount=type=bind,source=target/container_scripts,target=/tmp/container_scripts \
    --mount=type=cache,target=/root/.cache/pip,sharing=locked \
    PIP_NO_CACHE_DIR=0 bash /tmp/container_scripts/upgrade_ensurepip.sh
# END: UPGRADE_ENSUREPIP

ENTRYPOINT ["/opt/apache/beam/boot"]

####
# Pull and add third party licenses to the image if pull_licenses is true.
# Use multistage build to eliminate unwanted changes to beam image due to
# extra dependencies needed to pull licenses.
####

FROM beam AS third_party_licenses
ARG pull_licenses
# Add golang licenses.
COPY  target/go-licenses/* /opt/apache/beam/third_party_licenses/golang/

COPY target/license_scripts /tmp/license_scripts/
# Load-bearing marker block: downstream Dockerfile generators replace this
# section to generate third-party Python licenses from staged tooling wheels
# instead of fetching from PyPI.
# BEGIN: GENERATE_LICENSES
RUN --mount=type=bind,source=target/container_scripts,target=/tmp/container_scripts \
    if [ "$pull_licenses" = "true" ]; then \
      bash /tmp/container_scripts/generate_licenses.sh; \
    fi
# END: GENERATE_LICENSES

FROM beam
ARG pull_licenses
COPY --from=third_party_licenses /opt/apache/beam/third_party_licenses /opt/apache/beam/third_party_licenses
RUN if [ "$pull_licenses" != "true" ] ; then \
      rm -rf /opt/apache/beam/third_party_licenses ; \
    fi
