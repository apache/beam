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

/**
 * Iceberg table maintenance operations, such as snapshot expiration and orphan file cleanup, and
 * their internal building blocks.
 *
 * <p>Only the maintenance operations and their result types (such as {@link
 * org.apache.beam.sdk.io.iceberg.maintenance.ExpireSnapshotsResult}) are part of Beam's public API.
 * Other classes in this package, including those annotated {@code @Internal}, may change without
 * notice.
 */
package org.apache.beam.sdk.io.iceberg.maintenance;
