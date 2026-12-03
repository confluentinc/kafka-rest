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

import org.junit.jupiter.api.Test;

public class SchemaIdDeserializerTest {

  private final SchemaIdDeserializer deserializer =
      new SchemaIdDeserializer((topic, data) -> data == null ? null : "decoded") {};

  @Test
  public void deserialize_returnsDecodedValueWithSchemaId() {
    SchemaIdDeserializer.ValueWithSchemaId result =
        (SchemaIdDeserializer.ValueWithSchemaId)
            deserializer.deserialize("topic", new byte[] {0, 0, 0, 1, 2, 42});

    assertEquals("decoded", result.getValue());
    assertEquals(258, result.getSchemaId());
  }

  @Test
  public void deserialize_null_returnsNull() {
    assertNull(deserializer.deserialize("topic", null));
  }
}
