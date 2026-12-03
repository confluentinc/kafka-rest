/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.kafkarest.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.confluent.kafkarest.ConsumerInstanceId;
import io.confluent.kafkarest.ConsumerRecordAndSize;
import io.confluent.kafkarest.KafkaRestConfig;
import io.confluent.kafkarest.converters.AvroConverter;
import io.confluent.kafkarest.entities.ConsumerInstanceConfig;
import io.confluent.kafkarest.entities.ConsumerRecord;
import io.confluent.kafkarest.entities.EmbeddedFormat;
import java.util.Properties;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.junit.jupiter.api.Test;

public class SchemaKafkaConsumerStateTest {

  @Test
  public void createConsumerRecord_stringKey_isJsonString() {
    ConsumerRecord<JsonNode, JsonNode> record = createConsumerRecord("XKfyxY0BHaCNo1mUu5ky");

    assertEquals(TextNode.valueOf("XKfyxY0BHaCNo1mUu5ky"), record.getKey());
    assertEquals(TextNode.valueOf("value"), record.getValue());
  }

  @Test
  public void createConsumerRecord_nullStringKey_isJsonNull() {
    ConsumerRecord<JsonNode, JsonNode> record = createConsumerRecord(null);

    assertTrue(record.getKey().isNull());
  }

  @Test
  public void createConsumerRecordAndSize_escapedStringKey_countsItsJsonSize() {
    // 100 NUL characters are 100 UTF-8 bytes, but each becomes \u0000 in the JSON response.
    String key = new String(new char[100]);

    long size = createConsumerRecordAndSize(key).getSize();

    // The key's JSON is 602 bytes: 100 * 6 escaped characters and two quotes. The value
    // "value" adds its own JSON size, as the Avro converter counts it.
    assertEquals(602 + "\"value\"".length(), size);
  }

  private static ConsumerRecord<JsonNode, JsonNode> createConsumerRecord(String key) {
    return createConsumerRecordAndSize(key).getRecord();
  }

  private static ConsumerRecordAndSize<JsonNode, JsonNode> createConsumerRecordAndSize(String key) {
    SchemaKafkaConsumerState state =
        new SchemaKafkaConsumerState(
            new KafkaRestConfig(new Properties()),
            ConsumerInstanceConfig.create(
                /* id= */ null,
                /* name= */ null,
                EmbeddedFormat.AVRO,
                /* autoOffsetReset= */ null,
                /* autoCommitEnable= */ null,
                /* responseMinBytes= */ null,
                /* requestWaitMs= */ null,
                ConsumerInstanceConfig.KEY_FORMAT_STRING),
            new ConsumerInstanceId("group", "instance"),
            new MockConsumer<>(OffsetResetStrategy.EARLIEST, "group"),
            new AvroConverter());
    return state.createConsumerRecord(
        new org.apache.kafka.clients.consumer.ConsumerRecord<>("topic", 0, 42L, key, "value"));
  }
}
