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

package io.confluent.kafkarest.entities.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.ValueInstantiationException;
import io.confluent.kafkarest.entities.ConsumerInstanceConfig;
import io.confluent.rest.exceptions.RestConstraintViolationException;
import org.junit.jupiter.api.Test;

public class CreateConsumerInstanceRequestTest {

  private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

  @Test
  public void keyFormatString_withSchemaFormat_isPassedOn() throws Exception {
    CreateConsumerInstanceRequest request =
        JSON_MAPPER.readValue(
            "{\"format\": \"protobuf\", \"key.format\": \"STRING\"}",
            CreateConsumerInstanceRequest.class);

    assertEquals(
        ConsumerInstanceConfig.KEY_FORMAT_STRING,
        request.toConsumerInstanceConfig().getKeyFormat());
  }

  @Test
  public void withoutKeyFormat_keyFormatIsNull() throws Exception {
    CreateConsumerInstanceRequest request =
        JSON_MAPPER.readValue("{\"format\": \"protobuf\"}", CreateConsumerInstanceRequest.class);

    assertNull(request.toConsumerInstanceConfig().getKeyFormat());
  }

  @Test
  public void unknownKeyFormat_isRejected() {
    ValueInstantiationException e =
        assertThrows(
            ValueInstantiationException.class,
            () ->
                JSON_MAPPER.readValue(
                    "{\"format\": \"protobuf\", \"key.format\": \"avro\"}",
                    CreateConsumerInstanceRequest.class));

    assertInstanceOf(RestConstraintViolationException.class, e.getCause());
  }

  @Test
  public void keyFormat_withBinaryFormat_isRejected() {
    ValueInstantiationException e =
        assertThrows(
            ValueInstantiationException.class,
            () ->
                JSON_MAPPER.readValue(
                    "{\"format\": \"binary\", \"key.format\": \"string\"}",
                    CreateConsumerInstanceRequest.class));

    assertInstanceOf(RestConstraintViolationException.class, e.getCause());
  }
}
