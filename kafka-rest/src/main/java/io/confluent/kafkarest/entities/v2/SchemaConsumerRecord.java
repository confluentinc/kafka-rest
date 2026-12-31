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

package io.confluent.kafkarest.entities.v2;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafkarest.entities.ConsumerRecord;
import jakarta.annotation.Nullable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import java.util.Objects;
import java.util.StringJoiner;

public final class SchemaConsumerRecord {

  @NotNull @Nullable private final String topic;

  @Nullable private final JsonNode key;

  @Nullable private final JsonNode value;

  @PositiveOrZero @Nullable private final Integer partition;

  @PositiveOrZero @Nullable private final Long offset;

  @Nullable private final Integer keySchemaId;

  @Nullable private final Integer valueSchemaId;

  @Nullable private final String keySchemaGuid;

  @Nullable private final String valueSchemaGuid;

  @JsonCreator
  private SchemaConsumerRecord(
      @JsonProperty("topic") @Nullable String topic,
      @JsonProperty("key") @Nullable JsonNode key,
      @JsonProperty("value") @Nullable JsonNode value,
      @JsonProperty("partition") @Nullable Integer partition,
      @JsonProperty("offset") @Nullable Long offset,
      @JsonProperty("key_schema_id") @Nullable Integer keySchemaId,
      @JsonProperty("value_schema_id") @Nullable Integer valueSchemaId,
      @JsonProperty("key_schema_guid") @Nullable String keySchemaGuid,
      @JsonProperty("value_schema_guid") @Nullable String valueSchemaGuid) {
    this.topic = topic;
    this.key = key;
    this.value = value;
    this.partition = partition;
    this.offset = offset;
    this.keySchemaId = keySchemaId;
    this.valueSchemaId = valueSchemaId;
    this.keySchemaGuid = keySchemaGuid;
    this.valueSchemaGuid = valueSchemaGuid;
  }

  @JsonProperty
  @Nullable
  public String getTopic() {
    return topic;
  }

  @JsonProperty
  @Nullable
  public JsonNode getKey() {
    return key;
  }

  @JsonProperty
  @Nullable
  public JsonNode getValue() {
    return value;
  }

  @JsonProperty
  @Nullable
  public Integer getPartition() {
    return partition;
  }

  @JsonProperty
  @Nullable
  public Long getOffset() {
    return offset;
  }

  @JsonProperty("key_schema_id")
  @Nullable
  public Integer getKeySchemaId() {
    return keySchemaId;
  }

  @JsonProperty("value_schema_id")
  @Nullable
  public Integer getValueSchemaId() {
    return valueSchemaId;
  }

  @JsonProperty("key_schema_guid")
  @Nullable
  public String getKeySchemaGuid() {
    return keySchemaGuid;
  }

  @JsonProperty("value_schema_guid")
  @Nullable
  public String getValueSchemaGuid() {
    return valueSchemaGuid;
  }

  public static SchemaConsumerRecord fromConsumerRecord(ConsumerRecord<JsonNode, JsonNode> record) {
    if (record.getPartition() < 0) {
      throw new IllegalArgumentException();
    }
    if (record.getOffset() < 0) {
      throw new IllegalArgumentException();
    }
    return new SchemaConsumerRecord(
        Objects.requireNonNull(record.getTopic()),
        record.getKey(),
        record.getValue(),
        record.getPartition(),
        record.getOffset(),
        record.getKeySchemaId(),
        record.getValueSchemaId(),
        record.getKeySchemaGuid(),
        record.getValueSchemaGuid());
  }

  public ConsumerRecord<JsonNode, JsonNode> toConsumerRecord() {
    if (topic == null) {
      throw new IllegalStateException();
    }
    if (partition == null || partition < 0) {
      throw new IllegalStateException();
    }
    if (offset == null || offset < 0) {
      throw new IllegalStateException();
    }
    return ConsumerRecord.create(
        topic,
        key,
        value,
        partition,
        offset,
        keySchemaId,
        valueSchemaId,
        keySchemaGuid,
        valueSchemaGuid);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    SchemaConsumerRecord that = (SchemaConsumerRecord) o;
    return Objects.equals(topic, that.topic)
        && Objects.equals(key, that.key)
        && Objects.equals(value, that.value)
        && Objects.equals(partition, that.partition)
        && Objects.equals(offset, that.offset)
        && schemasEqual(that);
  }

  private boolean schemasEqual(SchemaConsumerRecord that) {
    return Objects.equals(keySchemaId, that.keySchemaId)
        && Objects.equals(valueSchemaId, that.valueSchemaId)
        && Objects.equals(keySchemaGuid, that.keySchemaGuid)
        && Objects.equals(valueSchemaGuid, that.valueSchemaGuid);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        topic,
        key,
        value,
        partition,
        offset,
        keySchemaId,
        valueSchemaId,
        keySchemaGuid,
        valueSchemaGuid);
  }

  @Override
  public String toString() {
    return new StringJoiner(", ", SchemaConsumerRecord.class.getSimpleName() + "[", "]")
        .add("topic='" + topic + "'")
        .add("key=" + key)
        .add("value=" + value)
        .add("partition=" + partition)
        .add("offset=" + offset)
        .add("keySchemaId=" + keySchemaId)
        .add("valueSchemaId=" + valueSchemaId)
        .add("keySchemaGuid=" + keySchemaGuid)
        .add("valueSchemaGuid=" + valueSchemaGuid)
        .toString();
  }
}
