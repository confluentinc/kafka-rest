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
import static org.junit.jupiter.api.Assertions.assertNull;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import java.util.Collections;
import org.junit.jupiter.api.Test;

public class AbstractSchemaIdDeserializerTest {

  private static final byte[] PREFIXED_ID_258 = new byte[] {0, 0, 0, 1, 2, 42};

  @Test
  public void deserialize_returnsDecodedValueWithSchemaId() {
    AbstractSchemaIdDeserializer deserializer = deserializer("decoded");

    AbstractSchemaIdDeserializer.ValueWithSchemaId result =
        (AbstractSchemaIdDeserializer.ValueWithSchemaId)
            deserializer.deserialize("topic", PREFIXED_ID_258);

    assertEquals("decoded", result.getValue());
    assertEquals(Integer.valueOf(258), result.getSchemaId());
    assertNull(result.getSchemaGuid());
  }

  @Test
  public void deserialize_dataDecodedToNull_keepsSchemaId() {
    AbstractSchemaIdDeserializer deserializer = deserializer(null);

    AbstractSchemaIdDeserializer.ValueWithSchemaId result =
        (AbstractSchemaIdDeserializer.ValueWithSchemaId)
            deserializer.deserialize("topic", PREFIXED_ID_258);

    assertNull(result.getValue());
    assertEquals(Integer.valueOf(258), result.getSchemaId());
  }

  @Test
  public void deserialize_null_returnsNull() {
    assertNull(deserializer("decoded").deserialize("topic", null));
  }

  private static AbstractSchemaIdDeserializer deserializer(Object decoded) {
    AbstractSchemaIdDeserializer deserializer =
        new AbstractSchemaIdDeserializer(
            (topic, data) -> decoded, AvroSchema.TYPE, KafkaAvroDeserializerConfig::new) {};
    deserializer.configure(
        Collections.singletonMap("schema.registry.url", "mock://abstract-schema-id-test"),
        /* isKey= */ false);
    return deserializer;
  }
}
