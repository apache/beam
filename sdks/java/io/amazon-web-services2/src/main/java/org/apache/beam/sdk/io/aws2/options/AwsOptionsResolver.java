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
package org.apache.beam.sdk.io.aws2.options;

import java.net.URI;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.regions.Region;

/**
 * Resolves the effective AWS client settings from {@link AwsOptions}, giving newer options
 * precedence over the deprecated options they replace.
 */
public final class AwsOptionsResolver {

  private AwsOptionsResolver() {}

  /**
   * Returns the effective region: {@code --awsRegionName} if set, otherwise the deprecated {@code
   * --awsRegion} (which defaults to the AWS default region provider chain).
   */
  @SuppressWarnings("deprecation") // getAwsRegion is deprecated in favor of getAwsRegionName
  public static @Nullable Region region(AwsOptions options) {
    String regionName = trimToNull(options.getAwsRegionName());
    return regionName != null ? Region.of(regionName) : options.getAwsRegion();
  }

  /**
   * Returns the effective endpoint: {@code --awsEndpointUrl} if set, otherwise the deprecated
   * {@code --endpoint}.
   *
   * @throws IllegalArgumentException if {@code --awsEndpointUrl} is not a valid URI with a scheme
   *     and host.
   */
  @SuppressWarnings("deprecation") // getEndpoint is deprecated in favor of getAwsEndpointUrl
  public static @Nullable URI endpoint(AwsOptions options) {
    String endpointUrl = trimToNull(options.getAwsEndpointUrl());
    if (endpointUrl == null) {
      return options.getEndpoint();
    }
    URI uri;
    try {
      uri = URI.create(endpointUrl);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid --awsEndpointUrl: " + endpointUrl, e);
    }
    if (uri.getScheme() == null || uri.getRawAuthority() == null) {
      throw new IllegalArgumentException(
          "Invalid --awsEndpointUrl (must include scheme and host, e.g. https://localhost:4566): "
              + endpointUrl);
    }
    return uri;
  }

  private static @Nullable String trimToNull(@Nullable String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }
}
