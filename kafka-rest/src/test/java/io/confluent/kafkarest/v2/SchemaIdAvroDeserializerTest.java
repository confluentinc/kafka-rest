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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class SchemaIdAvroDeserializerTest {

  private static final String SCOPE = "schema-id-avro-deserializer-test";
  private static final String TOPIC = "cars";

  @AfterEach
  public void tearDown() {
    MockSchemaRegistry.dropScope(SCOPE);
  }

  @Test
  public void deserialize_schemaIdInPayload_returnsSchemaId() {
    KafkaAvroSerializer serializer = serializer(/* guidInHeader= */ false);
    Headers headers = new ProducerRecord<>(TOPIC, "beetle").headers();
    byte[] data = serializer.serialize(TOPIC, headers, "beetle");

    AbstractSchemaIdDeserializer.ValueWithSchemaId result =
        (AbstractSchemaIdDeserializer.ValueWithSchemaId)
            deserializer().deserialize(TOPIC, headers, data);

    assertEquals("beetle", result.getValue().toString());
    assertEquals(Integer.valueOf(ByteBuffer.wrap(data, 1, 4).getInt()), result.getSchemaId());
    assertNull(result.getSchemaGuid());
  }

  @Test
  public void deserialize_schemaGuidInHeader_returnsSchemaGuid() {
    KafkaAvroSerializer serializer = serializer(/* guidInHeader= */ true);
    Headers headers = new ProducerRecord<>(TOPIC, "beetle").headers();
    byte[] data = serializer.serialize(TOPIC, headers, "beetle");

    AbstractSchemaIdDeserializer.ValueWithSchemaId result =
        (AbstractSchemaIdDeserializer.ValueWithSchemaId)
            deserializer().deserialize(TOPIC, headers, data);

    assertEquals("beetle", result.getValue().toString());
    assertNull(result.getSchemaId());
    assertNotNull(result.getSchemaGuid());
  }

  private static KafkaAvroSerializer serializer(boolean guidInHeader) {
    Map<String, Object> configs = registryConfigs();
    configs.put("auto.register.schemas", true);
    if (guidInHeader) {
      configs.put("value.schema.id.serializer", HeaderSchemaIdSerializer.class.getName());
    }
    KafkaAvroSerializer serializer = new KafkaAvroSerializer();
    serializer.configure(configs, /* isKey= */ false);
    return serializer;
  }

  private static SchemaIdAvroDeserializer deserializer() {
    SchemaIdAvroDeserializer deserializer = new SchemaIdAvroDeserializer();
    deserializer.configure(registryConfigs(), /* isKey= */ false);
    return deserializer;
  }

  private static Map<String, Object> registryConfigs() {
    Map<String, Object> configs = new HashMap<>();
    configs.put("schema.registry.url", "mock://" + SCOPE);
    return configs;
  }
}
