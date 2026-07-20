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

import java.nio.charset.StandardCharsets;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.testng.Assert;
import org.testng.annotations.Test;


/**
 * Unit tests for {@link ZtoCustomDecoder}. Test instances are not shared across threads.
 */
public class ZtoCustomDecoderTest {
  @Test
  public void testDecodeObjectMessage() {
    ZtoCustomDecoder decoder = new ZtoCustomDecoder();
    decoder.init(null, null, null, longTimeSchema());

    GenericRow row = decoder.decode(("""
        {
          "@timestamp": "2026-07-20T05:47:40Z",
          "cluster": "c1",
          "container": {"id": "container-1"},
          "message": {
            "msg": "request complete",
            "request_id": "trace-1",
            "status": "200",
            "user_id": "u1",
            "event": "served"
          },
          "pod_labels": {
            "app": "orders",
            "environment": "prod"
          }
        }
        """).getBytes(StandardCharsets.UTF_8), new GenericRow());

    Assert.assertNotNull(row);
    Assert.assertEquals(row.getValue("ts"), 1784526460000L);
    Assert.assertEquals(row.getValue("cluster"), "c1");
    Assert.assertEquals(row.getValue("container"), "container-1");
    Assert.assertEquals(row.getValue("msg"), "request complete");
    Assert.assertEquals(row.getValue("message__x_gr_trace_id"), "trace-1");
    Assert.assertEquals(row.getValue("message__status"), "200");
    Assert.assertEquals(row.getValue("message__user_id"), "u1");
    Assert.assertEquals(row.getValue("message__event"), "served");
    Assert.assertEquals(row.getValue("pod_labels__app"), "orders");
    Assert.assertEquals(row.getValue("pod_labels__environment"), "prod");
    Assert.assertEquals(row.getValue("service_name"), "orders");
    Assert.assertEquals(row.getValue("environment_name"), "prod");
    Assert.assertEquals(row.getValue("logstore_index"), "logstore_index_default");
  }

  @Test
  public void testDecodeStringMessageWithOffsetAndLength() {
    ZtoCustomDecoder decoder = new ZtoCustomDecoder();
    decoder.init(null, null, null, longTimeSchema());

    byte[] payload = ("""
        prefix{"timestamp":"2026-07-20 05:47:40.0","container":"container-2","message":"plain text"}suffix
        """).getBytes(StandardCharsets.UTF_8);
    GenericRow row = decoder.decode(payload, 6, payload.length - 13, new GenericRow());

    Assert.assertNotNull(row);
    Assert.assertEquals(row.getValue("ts"), 1784526460000L);
    Assert.assertEquals(row.getValue("container"), "container-2");
    Assert.assertEquals(row.getValue("msg"), "plain text");
  }

  @Test
  public void testStringTimeColumn() {
    ZtoCustomDecoder decoder = new ZtoCustomDecoder();
    decoder.init(null, null, null, stringTimeSchema());

    GenericRow row = decoder.decode("{\"@timestamp\":\"2026-07-20T05:47:40Z\"}".getBytes(StandardCharsets.UTF_8),
        new GenericRow());

    Assert.assertNotNull(row);
    Assert.assertEquals(row.getValue("ts"), "2026-07-20 05:47:40.0");
  }

  @Test
  public void testMalformedPayloadReturnsFallbackRow() {
    ZtoCustomDecoder decoder = new ZtoCustomDecoder();
    decoder.init(null, null, null, longTimeSchema());

    GenericRow row = decoder.decode("not-json".getBytes(StandardCharsets.UTF_8), new GenericRow());

    Assert.assertNotNull(row);
    Assert.assertTrue((Long) row.getValue("ts") > 0L);
    Assert.assertEquals(row.getValue("message_json_raw"), "{}");
    Assert.assertEquals(row.getValue("logstore_index"), "logstore_index_default");
  }

  private static Schema longTimeSchema() {
    return new Schema.SchemaBuilder()
        .addDateTime("ts", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
  }

  private static Schema stringTimeSchema() {
    return new Schema.SchemaBuilder()
        .addSingleValueDimension("ts", FieldSpec.DataType.STRING)
        .build();
  }
}
