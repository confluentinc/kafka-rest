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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.kafkarest.ConsumerInstanceId;
import io.confluent.kafkarest.ConsumerRecordAndSize;
import io.confluent.kafkarest.KafkaRestConfig;
import io.confluent.kafkarest.entities.ConsumerInstanceConfig;
import io.confluent.kafkarest.entities.EmbeddedFormat;
import io.confluent.kafkarest.exceptions.KafkaRestExceptionMapper;
import io.confluent.rest.entities.ErrorMessage;
import jakarta.ws.rs.core.Response;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;

public class JsonKafkaConsumerStateTest {

  private final JsonKafkaConsumerState state =
      new JsonKafkaConsumerState(
          new KafkaRestConfig(),
          ConsumerInstanceConfig.create(EmbeddedFormat.JSON),
          new ConsumerInstanceId("group", "instance"),
          new MockConsumer<>(OffsetResetStrategy.EARLIEST, "group"));

  @Test
  public void createConsumerRecord_valueLargerThanDefaultJacksonStringLimit_doesNotThrow() {
    // Regression test for INC-13627: values >20_000_000 chars used to throw
    // StreamConstraintsException.
    int stringLength = 20_000_001;
    String largeJsonStringValue = "\"" + "a".repeat(stringLength) + "\"";
    ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "topic",
            /* partition= */ 0,
            /* offset= */ 0,
            /* key= */ null,
            largeJsonStringValue.getBytes(StandardCharsets.UTF_8));

    ConsumerRecordAndSize<Object, Object> result =
        assertDoesNotThrow(() -> state.createConsumerRecord(record));

    assertEquals(stringLength, ((String) result.getRecord().getValue()).length());
  }

  @Test
  public void createConsumerRecord_valueNotJson_throwsWithRecordLocation() {
    ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "orders",
            /* partition= */ 3,
            /* offset= */ 42,
            /* key= */ "\"k\"".getBytes(StandardCharsets.UTF_8),
            "not-json".getBytes(StandardCharsets.UTF_8));

    SerializationException e =
        assertThrows(SerializationException.class, () -> state.createConsumerRecord(record));

    assertTrue(
        e.getMessage()
            .startsWith(
                "Error deserializing value of the record in partition orders-3 at offset 42 as"
                    + " JSON: Unrecognized token 'not'"),
        e.getMessage());
    // The reason comes from Jackson's original message, without its source location.
    assertTrue(!e.getMessage().contains("Source:"), e.getMessage());
  }

  @Test
  public void createConsumerRecord_keyNotJson_throwsWithRecordLocation() {
    ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "orders",
            /* partition= */ 0,
            /* offset= */ 7,
            /* key= */ "{\"a\":".getBytes(StandardCharsets.UTF_8),
            "{}".getBytes(StandardCharsets.UTF_8));

    SerializationException e =
        assertThrows(SerializationException.class, () -> state.createConsumerRecord(record));

    assertTrue(
        e.getMessage()
            .startsWith(
                "Error deserializing key of the record in partition orders-0 at offset 7 as JSON: "),
        e.getMessage());
  }

  @Test
  public void createConsumerRecord_valueNotJson_mapsToUnprocessableEntity() {
    ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "orders",
            /* partition= */ 1,
            /* offset= */ 9,
            /* key= */ null,
            "not-json".getBytes(StandardCharsets.UTF_8));
    SerializationException e =
        assertThrows(SerializationException.class, () -> state.createConsumerRecord(record));

    Response response = new KafkaRestExceptionMapper(/* restConfig= */ null).toResponse(e);

    assertEquals(422, response.getStatus());
    ErrorMessage body = assertInstanceOf(ErrorMessage.class, response.getEntity());
    assertEquals(42207, body.getErrorCode());
    assertTrue(
        body.getMessage()
            .startsWith(
                "Error deserializing value of the record in partition orders-1 at offset 9 as"
                    + " JSON: "),
        body.getMessage());
  }
}
