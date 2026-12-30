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
package org.apache.beam.runners.flink.translation.types;

/**
 * An {@link Iterable} that decodes its elements from disk each time it is iterated.
 *
 * <p>It may not fit in memory, so when a record's coder is a {@link
 * org.apache.beam.sdk.values.WindowedValues.WindowedValueCoder} of a {@link
 * org.apache.beam.sdk.coders.KvCoder} (including wrapped in {@link
 * org.apache.beam.sdk.coders.NullableCoder}), {@link CoderTypeSerializer#copy(Object)} copies only
 * the key and shares the iterable. This is safe because iterations never share element instances.
 * Otherwise {@link CoderTypeSerializer#copy(Object)} falls back to cloning the full record.
 */
public interface DiskBackedIterable<T> extends Iterable<T> {}
