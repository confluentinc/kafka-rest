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

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Wraps a Schema Registry deserializer and keeps the schema id of the wire format: it returns the
 * decoded data together with the id from bytes 1 to 4.
 */
public abstract class SchemaIdDeserializer implements Deserializer<Object> {

  private final Deserializer<?> delegate;

  protected SchemaIdDeserializer(Deserializer<?> delegate) {
    this.delegate = Objects.requireNonNull(delegate);
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    delegate.configure(configs, isKey);
  }

  @Override
  public Object deserialize(String topic, byte[] data) {
    return deserialize(topic, null, data);
  }

  @Override
  public Object deserialize(String topic, Headers headers, byte[] data) {
    Object value = delegate.deserialize(topic, headers, data);
    if (value == null) {
      return null;
    }
    return new ValueWithSchemaId(value, ByteBuffer.wrap(data, 1, 4).getInt());
  }

  @Override
  public void close() {
    delegate.close();
  }

  public static final class ValueWithSchemaId {

    private final Object value;
    private final int schemaId;

    public ValueWithSchemaId(Object value, int schemaId) {
      this.value = Objects.requireNonNull(value);
      this.schemaId = schemaId;
    }

    public Object getValue() {
      return value;
    }

    public int getSchemaId() {
      return schemaId;
    }
  }
}
