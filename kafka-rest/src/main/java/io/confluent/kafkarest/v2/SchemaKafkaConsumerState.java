/*
 * Copyright 2018 Confluent Inc.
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

import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafkarest.ConsumerInstanceId;
import io.confluent.kafkarest.ConsumerRecordAndSize;
import io.confluent.kafkarest.KafkaRestConfig;
import io.confluent.kafkarest.converters.SchemaConverter;
import io.confluent.kafkarest.entities.ConsumerInstanceConfig;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Schema-specific implementation of KafkaConsumerState, which decodes into Objects or primitive
 * types.
 */
public final class SchemaKafkaConsumerState
    extends KafkaConsumerState<Object, Object, JsonNode, JsonNode> {

  private final SchemaConverter schemaConverter;

  public SchemaKafkaConsumerState(
      KafkaRestConfig config,
      ConsumerInstanceConfig consumerInstanceConfig,
      ConsumerInstanceId instanceId,
      Consumer consumer,
      SchemaConverter schemaConverter) {
    super(config, consumerInstanceConfig, instanceId, consumer);
    this.schemaConverter = schemaConverter;
  }

  @Override
  public ConsumerRecordAndSize<JsonNode, JsonNode> createConsumerRecord(
      ConsumerRecord<Object, Object> record) {
    SchemaConverter.JsonNodeAndSize keyNode = schemaConverter.toJson(withoutSchemaId(record.key()));
    SchemaConverter.JsonNodeAndSize valueNode =
        schemaConverter.toJson(withoutSchemaId(record.value()));
    return new ConsumerRecordAndSize<>(
        io.confluent.kafkarest.entities.ConsumerRecord.create(
            record.topic(),
            keyNode.getJson(),
            valueNode.getJson(),
            record.partition(),
            record.offset(),
            schemaIdOf(record.key()),
            schemaIdOf(record.value()),
            schemaGuidOf(record.key()),
            schemaGuidOf(record.value())),
        keyNode.getSize() + valueNode.getSize());
  }

  private static Object withoutSchemaId(Object data) {
    return data instanceof AbstractSchemaIdDeserializer.ValueWithSchemaId
        ? ((AbstractSchemaIdDeserializer.ValueWithSchemaId) data).getValue()
        : data;
  }

  private static Integer schemaIdOf(Object data) {
    return data instanceof AbstractSchemaIdDeserializer.ValueWithSchemaId
        ? ((AbstractSchemaIdDeserializer.ValueWithSchemaId) data).getSchemaId()
        : null;
  }

  private static String schemaGuidOf(Object data) {
    if (!(data instanceof AbstractSchemaIdDeserializer.ValueWithSchemaId)) {
      return null;
    }
    UUID guid = ((AbstractSchemaIdDeserializer.ValueWithSchemaId) data).getSchemaGuid();
    return guid != null ? guid.toString() : null;
  }
}
