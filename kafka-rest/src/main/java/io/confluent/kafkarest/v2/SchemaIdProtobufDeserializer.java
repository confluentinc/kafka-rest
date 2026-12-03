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

import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;

/** An {@link AbstractSchemaIdDeserializer} for {@link KafkaProtobufDeserializer}. */
public final class SchemaIdProtobufDeserializer extends AbstractSchemaIdDeserializer {

  public SchemaIdProtobufDeserializer() {
    super(
        new KafkaProtobufDeserializer<>(),
        ProtobufSchema.TYPE,
        KafkaProtobufDeserializerConfig::new);
  }
}
