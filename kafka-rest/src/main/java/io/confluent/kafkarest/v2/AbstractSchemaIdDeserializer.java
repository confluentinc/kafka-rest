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

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import io.confluent.kafka.serializers.schema.id.SchemaIdDeserializer;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Wraps a Schema Registry deserializer and keeps the schema id or GUID the data was written with.
 * The schema id deserializer of the delegate's configuration ({@code key.schema.id.deserializer} or
 * {@code value.schema.id.deserializer}) reads it, from the record's headers or the payload's
 * prefix, exactly as the delegate does.
 */
public abstract class AbstractSchemaIdDeserializer implements Deserializer<Object> {

  private final Deserializer<?> delegate;
  private final String schemaType;
  private final Function<Map<String, ?>, AbstractKafkaSchemaSerDeConfig> configFactory;
  private SchemaIdDeserializer schemaIdDeserializer;
  private boolean isKey;

  protected AbstractSchemaIdDeserializer(
      Deserializer<?> delegate,
      String schemaType,
      Function<Map<String, ?>, AbstractKafkaSchemaSerDeConfig> configFactory) {
    this.delegate = Objects.requireNonNull(delegate);
    this.schemaType = Objects.requireNonNull(schemaType);
    this.configFactory = Objects.requireNonNull(configFactory);
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    delegate.configure(configs, isKey);
    AbstractKafkaSchemaSerDeConfig config = configFactory.apply(configs);
    this.schemaIdDeserializer =
        isKey ? config.keySchemaIdDeserializer() : config.valueSchemaIdDeserializer();
    this.isKey = isKey;
  }

  @Override
  public Object deserialize(String topic, byte[] data) {
    return deserialize(topic, null, data);
  }

  @Override
  public Object deserialize(String topic, Headers headers, byte[] data) {
    if (data == null) {
      return null;
    }
    Object value = delegate.deserialize(topic, headers, data);
    SchemaId schemaId = new SchemaId(schemaType);
    schemaIdDeserializer.deserialize(topic, isKey, headers, data, schemaId);
    return new ValueWithSchemaId(value, schemaId.getId(), schemaId.getGuid());
  }

  @Override
  public void close() {
    delegate.close();
    if (schemaIdDeserializer != null) {
      try {
        schemaIdDeserializer.close();
      } catch (IOException e) {
        throw new SerializationException("Error closing schema id deserializer", e);
      }
    }
  }

  public static final class ValueWithSchemaId {

    private final Object value;
    private final Integer schemaId;
    private final UUID schemaGuid;

    public ValueWithSchemaId(Object value, Integer schemaId, UUID schemaGuid) {
      this.value = value;
      this.schemaId = schemaId;
      this.schemaGuid = schemaGuid;
    }

    public Object getValue() {
      return value;
    }

    public Integer getSchemaId() {
      return schemaId;
    }

    public UUID getSchemaGuid() {
      return schemaGuid;
    }
  }
}
