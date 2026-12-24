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
package org.apache.beam.sdk.util;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.util.RowJson.UnsupportedRowJsonException;
import org.apache.beam.sdk.values.Row;

/**
 * Utilities for working with {@link RowJson.RowJsonSerializer} and {@link
 * RowJson.RowJsonDeserializer}.
 */
@Internal
public class RowJsonUtils {

  // The maximum string length for the JSON parser, set to 100 MB.
  public static final int MAX_STRING_LENGTH = 100 * 1024 * 1024;

  //
  private static int defaultBufferLimit;

  private static final boolean STREAM_READ_CONSTRAINTS_AVAILABLE = streamReadConstraintsAvailable();

  /**
   * Increase the default jackson-databind stream read constraint.
   *
   * <p>In Jackson 2.15, a new constraint is added on the max string length of JSON parsing, see
   * https://github.com/FasterXML/jackson-core/issues/863. The default is 20M characters. This is
   * too small for some of our users. This method allows users to increase this limit.
   */
  public static synchronized void increaseDefaultStreamReadConstraints(int newLimit) {
    if (!STREAM_READ_CONSTRAINTS_AVAILABLE) {
      return;
    }
    if (newLimit > defaultBufferLimit) {
      com.fasterxml.jackson.core.StreamReadConstraints.overrideDefaultStreamReadConstraints(
          com.fasterxml.jackson.core.StreamReadConstraints.builder()
              .maxStringLength(newLimit)
              .build());
      defaultBufferLimit = newLimit;
    }
  }

  static {
    increaseDefaultStreamReadConstraints(MAX_STRING_LENGTH);
  }

  private static boolean streamReadConstraintsAvailable() {
    try {
      Class.forName("com.fasterxml.jackson.core.StreamReadConstraints");
      return true;
    } catch (ClassNotFoundException e) {
      return false;
    }
  }

  private static class StreamReadConstraintsHelper {
    static void setStreamReadConstraints(JsonFactory jsonFactory, int sizeLimit) {
      com.fasterxml.jackson.core.StreamReadConstraints streamReadConstraints =
          com.fasterxml.jackson.core.StreamReadConstraints.builder()
              .maxStringLength(sizeLimit)
              .build();
      jsonFactory.setStreamReadConstraints(streamReadConstraints);
      jsonFactory.enable(
          com.fasterxml.jackson.core.StreamReadFeature.USE_FAST_DOUBLE_PARSER.mappedFeature());
    }
  }

  /**
   * Creates a thread-safe JsonFactory with custom stream read constraints.
   *
   * <p>This method encapsulates the logic to increase the default jackson-databind stream read
   * constraint to 100MB. This functionality was introduced in Jackson 2.15 causing string > 20MB
   * (5MB in <2.15.0) parsing failure. This has caused regressions in its dependencies including
   * Beam. Here we create a streamReadConstraints minimum size limit set to 100MB and exposing the
   * factory to higher limits. If needed, call this method during pipeline run time, e.g. in
   * DoFn.setup. This avoids a data race caused by modifying the global default settings.
   */
  public static JsonFactory createJsonFactory(int sizeLimit) {
    sizeLimit = Math.max(sizeLimit, MAX_STRING_LENGTH);
    if (STREAM_READ_CONSTRAINTS_AVAILABLE) {
      // Synchronize to avoid race condition with increaseDefaultStreamReadConstraints
      // which modifies static defaults that builder() and new JsonFactory() may read.
      synchronized (RowJsonUtils.class) {
        JsonFactory jsonFactory = new JsonFactory();
        StreamReadConstraintsHelper.setStreamReadConstraints(jsonFactory, sizeLimit);
        return jsonFactory;
      }
    } else {
      return new JsonFactory();
    }
  }

  public static ObjectMapper newObjectMapperWith(RowJson.RowJsonDeserializer deserializer) {
    SimpleModule module = new SimpleModule("rowDeserializationModule");
    module.addDeserializer(Row.class, deserializer);

    ObjectMapper objectMapper = new ObjectMapper(createJsonFactory(MAX_STRING_LENGTH));
    objectMapper.registerModule(module);

    return objectMapper;
  }

  public static ObjectMapper newObjectMapperWith(RowJson.RowJsonSerializer serializer) {
    SimpleModule module = new SimpleModule("rowSerializationModule");
    module.addSerializer(Row.class, serializer);

    ObjectMapper objectMapper = new ObjectMapper(createJsonFactory(MAX_STRING_LENGTH));
    objectMapper.registerModule(module);

    return objectMapper;
  }

  public static Row jsonToRow(ObjectMapper objectMapper, String jsonString) {
    try {
      return objectMapper.readValue(jsonString, Row.class);
    } catch (JsonParseException | JsonMappingException jsonException) {
      throw new UnsupportedRowJsonException("Unable to parse Row", jsonException);
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to parse json object: " + jsonString, e);
    }
  }

  public static Row jsonToRow(ObjectMapper objectMapper, byte[] jsonBytes) {
    try {
      return objectMapper.readValue(jsonBytes, Row.class);
    } catch (JsonParseException | JsonMappingException jsonException) {
      throw new UnsupportedRowJsonException("Unable to parse Row", jsonException);
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Unable to parse json object: " + new String(jsonBytes, StandardCharsets.UTF_8), e);
    }
  }

  public static Row jsonToRow(ObjectReader objectReader, String jsonString) {
    try {
      return objectReader.readValue(jsonString);
    } catch (JsonParseException | JsonMappingException jsonException) {
      throw new UnsupportedRowJsonException("Unable to parse Row", jsonException);
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to parse json object: " + jsonString, e);
    }
  }

  /**
   * Parses UTF-8 JSON bytes into a {@link Row} using {@code objectReader}. Enforces strict RFC 8259
   * UTF-8 validation (malformed UTF-8 byte sequences raise {@link UnsupportedRowJsonException}).
   */
  public static Row jsonToRow(ObjectReader objectReader, byte[] jsonBytes) {
    try {
      return objectReader.readValue(jsonBytes);
    } catch (JsonParseException | JsonMappingException jsonException) {
      throw new UnsupportedRowJsonException("Unable to parse Row", jsonException);
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Unable to parse json object: " + new String(jsonBytes, StandardCharsets.UTF_8), e);
    }
  }

  public static String rowToJson(ObjectMapper objectMapper, Row row) {
    try {
      return objectMapper.writeValueAsString(row);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Unable to serialize row: " + row, e);
    }
  }

  public static byte[] rowToJsonAsBytes(ObjectMapper objectMapper, Row row) {
    try {
      return objectMapper.writeValueAsBytes(row);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Unable to serialize row: " + row, e);
    }
  }

  public static String rowToJson(ObjectWriter objectWriter, Row row) {
    try {
      return objectWriter.writeValueAsString(row);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Unable to serialize row: " + row, e);
    }
  }

  public static byte[] rowToJsonAsBytes(ObjectWriter objectWriter, Row row) {
    try {
      return objectWriter.writeValueAsBytes(row);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Unable to serialize row: " + row, e);
    }
  }
}
