/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.custom.pinot.decoder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decodes ZTO log events from Kafka into the flattened Pinot schema used by vector log ingestion.
 *
 * <p>This decoder is stateless after initialization and can be shared by a single consuming segment thread.
 */
public class ZtoCustomDecoder implements StreamMessageDecoder<byte[]> {
  private static final Logger LOGGER = LoggerFactory.getLogger(ZtoCustomDecoder.class);
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final DateTimeFormatter TIMESTAMP_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.S").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter LOCAL_TIMESTAMP_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.S");
  private static final String TIME_COLUMN = "ts";

  private FieldSpec.DataType _timeColumnType = FieldSpec.DataType.LONG;
  private boolean _fallbackWarningLogged;

  @Override
  public void init(Map<String, String> props, Set<String> fieldsToRead, String topicName) {
  }

  @Override
  public void init(Set<String> fieldsToRead, StreamConfig streamConfig, TableConfig tableConfig, Schema schema) {
    FieldSpec timeFieldSpec = schema.getFieldSpecFor(TIME_COLUMN);
    if (timeFieldSpec != null) {
      _timeColumnType = timeFieldSpec.getDataType();
    }
  }

  @Override
  public GenericRow decode(byte[] payload, GenericRow destination) {
    return decode(payload, 0, payload.length, destination);
  }

  @Override
  public GenericRow decode(byte[] payload, int offset, int length, GenericRow destination) {
    JsonNode root;
    try {
      root = OBJECT_MAPPER.readTree(payload, offset, length);
    } catch (Exception e) {
      logFallbackWarning("Unable to decode ZTO Kafka payload. Ingesting fallback row.", e);
      populateFallbackRow(destination);
      return destination;
    }

    if (root == null || root.isNull() || !root.isObject()) {
      populateFallbackRow(destination);
      return destination;
    }

    try {
      // 1. ISOLATE AND SAVE THE INNER "MESSAGE" NODE AS JSON STRING
      JsonNode messageNode = root.path("message");
      if (messageNode.isMissingNode() || messageNode.isNull()) {
        destination.putValue("message_json_raw", "{}");
      } else if (messageNode.isObject() || messageNode.isArray()) {
        destination.putValue("message_json_raw", messageNode.toString());
      } else {
        destination.putValue("message_json_raw", messageNode.asText("{}"));
      }

      // 2. ROOT-LEVEL AND POD LABELS CAPTURE
      JsonNode labels = root.path("pod_labels");
      destination.putValue("pod_labels", labels.isMissingNode() ? "{}" : labels.toString());

      destination.putValue("cluster", root.path("cluster").asText(""));
      destination.putValue("filename", root.path("filename").asText(""));
      destination.putValue("log_source", root.path("log_source").asText(""));
      destination.putValue("namespace", root.path("namespace").asText(""));
      destination.putValue("node_name", root.path("node_name").asText(""));
      destination.putValue("pod", root.path("pod").asText(""));
      destination.putValue("pod_template_hash", root.path("pod_template_hash").asText(""));
      destination.putValue("stream", root.path("stream").asText(""));

      // Replicate container resolution (handles dynamic flat or nested layouts)
      JsonNode containerNode = root.path("container");
      String containerId = "";
      if (containerNode.isObject()) {
        containerId = containerNode.path("id").asText("");
      } else {
        containerId = root.path("container").asText("");
      }
      destination.putValue("container", containerId);

      // 3. TIMESTAMP PARSING
      JsonNode tsNode = root.path("@timestamp");
      if (tsNode.isMissingNode()) {
        tsNode = root.path("timestamp");
      }
      putTimestamp(destination, parseIso8601Time(tsNode.asText(null)));

      // 4. PARSE INNER MESSAGE LOG FIELDS (Multi-variant matching for "msg")
      String msgOutput = "";
      JsonNode messageObj = null;

      if (messageNode.isObject()) {
        messageObj = messageNode;
      } else if (messageNode.isTextual() && !messageNode.asText().isEmpty()) {
        try {
          messageObj = OBJECT_MAPPER.readTree(messageNode.asText());
        } catch (Exception e) {
          msgOutput = messageNode.asText();
        }
      }

      if (messageObj != null) {
        msgOutput = messageObj.path("msg").asText("");
        if (msgOutput.isEmpty()) {
          JsonNode innerLog = messageObj.path("log");
          if (innerLog.isObject()) {
            msgOutput = innerLog.path("msg").asText("");
            if (msgOutput.isEmpty()) {
              msgOutput = innerLog.path("message").asText("");
            }
          } else if (innerLog.isTextual()) {
            msgOutput = innerLog.asText();
          }
        }

        // Map nested properties into targeted schema fields
        destination.putValue("message__x_gr_trace_id", messageObj.path("request_id").asText(""));
        destination.putValue("message__status", messageObj.path("status").asText(""));
        destination.putValue("message__user_id", messageObj.path("user_id").asText(""));
        destination.putValue("message__event", messageObj.path("event").asText(""));
      } else {
        destination.putValue("message__x_gr_trace_id", "");
        destination.putValue("message__status", "");
        destination.putValue("message__user_id", "");
        destination.putValue("message__event", "");
      }

      if (msgOutput.isEmpty()) {
        msgOutput = root.path("log").asText("");
      }
      destination.putValue("msg", msgOutput);

      // 5. COALESCING IDENTIFIERS & ENVIRONMENT VALUES
      String appLabel = labels.path("app").asText("");
      String applicationLabel = labels.path("application").asText("");
      String envLabel = labels.path("environment").asText("");

      destination.putValue("pod_labels__app", appLabel);
      destination.putValue("pod_labels__application", applicationLabel);
      destination.putValue("pod_labels__environment", envLabel);

      String logstoreIndex = root.path("logstore_index").asText("");
      destination.putValue("logstore_index", logstoreIndex.isEmpty() ? "logstore_index_default" : logstoreIndex);

      String serviceName =
          !appLabel.isEmpty() ? appLabel : (!applicationLabel.isEmpty() ? applicationLabel : containerId);
      destination.putValue("service_name", serviceName);

      String environmentName = !envLabel.isEmpty() ? envLabel : root.path("environment").asText("");
      destination.putValue("environment_name", environmentName);

      return destination;
    } catch (Exception e) {
      logFallbackWarning("Unable to map ZTO Kafka payload. Ingesting fallback row.", e);
      populateFallbackRow(destination);
      return destination;
    }
  }

  private void logFallbackWarning(String message, Exception e) {
    if (!_fallbackWarningLogged) {
      LOGGER.warn("{} Subsequent fallback rows will not be logged by this decoder.", message, e);
      _fallbackWarningLogged = true;
    }
  }

  private void populateFallbackRow(GenericRow destination) {
    destination.putValue("message_json_raw", "{}");
    destination.putValue("pod_labels", "{}");
    destination.putValue("cluster", "");
    destination.putValue("filename", "");
    destination.putValue("log_source", "");
    destination.putValue("namespace", "");
    destination.putValue("node_name", "");
    destination.putValue("pod", "");
    destination.putValue("pod_template_hash", "");
    destination.putValue("stream", "");
    destination.putValue("container", "");
    putTimestamp(destination, System.currentTimeMillis());
    destination.putValue("msg", "");
    destination.putValue("message__x_gr_trace_id", "");
    destination.putValue("message__status", "");
    destination.putValue("message__user_id", "");
    destination.putValue("message__event", "");
    destination.putValue("pod_labels__app", "");
    destination.putValue("pod_labels__application", "");
    destination.putValue("pod_labels__environment", "");
    destination.putValue("logstore_index", "logstore_index_default");
    destination.putValue("service_name", "");
    destination.putValue("environment_name", "");
  }

  private void putTimestamp(GenericRow destination, long timestampMillis) {
    if (_timeColumnType == FieldSpec.DataType.STRING) {
      destination.putValue(TIME_COLUMN, TIMESTAMP_FORMATTER.format(Instant.ofEpochMilli(timestampMillis)));
    } else {
      destination.putValue(TIME_COLUMN, timestampMillis);
    }
  }

  private long parseIso8601Time(String timeStr) {
    if (timeStr == null || timeStr.isEmpty()) {
      return System.currentTimeMillis();
    }
    try {
      return Instant.parse(timeStr).toEpochMilli();
    } catch (DateTimeParseException e) {
      try {
        return LocalDateTime.parse(timeStr, LOCAL_TIMESTAMP_FORMATTER).toInstant(ZoneOffset.UTC).toEpochMilli();
      } catch (DateTimeParseException ignored) {
        return System.currentTimeMillis();
      }
    }
  }
}
