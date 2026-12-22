/*
 * Copyright 2023 Confluent Inc.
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

package io.confluent.kafkarest.exceptions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafkarest.exceptions.v3.ErrorResponse;
import io.confluent.kafkarest.response.StreamingResponse;
import io.confluent.rest.entities.ErrorMessage;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.util.concurrent.CompletionException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class KafkaRestExceptionMapperTest {

  private static final String UNAVAILABLE = SerializationErrors.SCHEMA_REGISTRY_UNAVAILABLE_MESSAGE;

  private KafkaRestExceptionMapper exceptionMapper;

  @BeforeEach
  public void setUp() {
    exceptionMapper = new KafkaRestExceptionMapper(null);
  }

  @Test
  public void serializationException_noKnownCause_isUnprocessableEntity() {
    verifyMapperResponse(new SerializationException("some message"), 422, 42207, "some message");
  }

  @Test
  public void serializationException_dataDoesNotMatchSchema_surfacesCause() {
    verifyMapperResponse(
        new SerializationException(
            "Error serializing JSON message",
            new SerializationException(
                "Validation error in JSON, Error report:\n{\n  \"schemaLocation\": \"#\"\n}")),
        422,
        42207,
        "Error serializing JSON message: Validation error in JSON, Error report: "
            + "{ \"schemaLocation\": \"#\" }");
  }

  @Test
  public void serializationException_ruleFailed_surfacesRuleName() {
    // ErrorAction throws "Rule failed: <name>", which serializeImpl wraps again.
    verifyMapperResponse(
        new SerializationException(
            "Error serializing Avro message",
            new SerializationException(
                "Rule failed: checkSsn", new Exception("Expr failed: 'message.ssn.size() == 9'"))),
        422,
        42207,
        "Error serializing Avro message: Rule failed: checkSsn: "
            + "Expr failed: 'message.ssn.size() == 9'");
  }

  @Test
  public void serializationException_subjectNotFound_isUnprocessableEntity() {
    verifyMapperResponse(
        new SerializationException(
            "Error retrieving Avro schema{\"type\":\"int\"}",
            new RestClientException("Subject 'topic-value' not found.", 404, 40401)),
        422,
        42207,
        "Error retrieving Avro schema{\"type\":\"int\"}: "
            + "Subject 'topic-value' not found.; error code: 40401");
  }

  @Test
  public void serializationException_schemaRegistryUnauthenticated_isUnauthorized() {
    verifyMapperResponse(
        new SerializationException(
            "Error registering Avro schema", new RestClientException("Unauthorized", 401, 40101)),
        401,
        40101,
        "Error registering Avro schema: Unauthorized; error code: 40101");
  }

  @Test
  public void serializationException_schemaRegistryForbidden_isForbidden() {
    // CPKAFKA-3412: used to be a 408.
    verifyMapperResponse(
        new SerializationException(
            "Error registering Avro schema",
            new RestClientException(
                "User is denied operation Write on Subject: topic-value", 403, 40301)),
        403,
        40301,
        "Error registering Avro schema: "
            + "User is denied operation Write on Subject: topic-value; error code: 40301");
  }

  @Test
  public void serializationException_schemaRegistryThrottled_isTooManyRequests() {
    verifyMapperResponse(
        new SerializationException(
            "Error retrieving Avro schema", new RestClientException("Too many", 429, 42901)),
        429,
        42901,
        "Error retrieving Avro schema: Too many; error code: 42901");
  }

  @Test
  public void serializationException_schemaRegistryServerError_isRetriableServerError() {
    verifyMapperResponse(
        new SerializationException(
            "Error retrieving Avro schema",
            new RestClientException("Internal Server Error", 500, 50001)),
        500,
        50003,
        UNAVAILABLE);
  }

  @Test
  public void serializationException_schemaRegistryConnectionRefused_isRetriableServerError() {
    verifyMapperResponse(
        new SerializationException(
            "Error serializing Avro message", new ConnectException("Connection refused")),
        500,
        50003,
        UNAVAILABLE);
  }

  @Test
  public void serializationException_schemaRegistryUnknownHost_isRetriableServerError() {
    verifyMapperResponse(
        new SerializationException(
            new IOException(new UnknownHostException("schema-registry.internal"))),
        500,
        50003,
        UNAVAILABLE);
  }

  @Test
  public void serializationException_wrappedInCompletionException_isClassified() {
    verifyMapperResponse(
        new CompletionException(
            new SerializationException(
                "Error registering Avro schema", new RestClientException("Forbidden", 403, 40301))),
        403,
        40301,
        "Error registering Avro schema: Forbidden; error code: 40301");
  }

  @Test
  public void otherKafkaException_isHandledByKafkaExceptionMapper() {
    verifyMapperResponse(new AuthorizationException("denied"), 403, 40301, "denied");
  }

  @Test
  public void streamingResponse_usesSameMapping() {
    // v3 produce maps errors through StreamingResponse, which used to answer 500 "Kafka error".
    ErrorResponse response =
        StreamingResponse.toErrorResponse(
            new SerializationException(
                "Error serializing Avro message",
                new SerializationException("Rule failed: checkSsn")));
    assertEquals(42207, response.getErrorCode());
    assertEquals("Error serializing Avro message: Rule failed: checkSsn", response.getMessage());
  }

  private void verifyMapperResponse(
      Throwable throwable, int status, int errorCode, String message) {
    Response response = exceptionMapper.toResponse(throwable);
    assertNotNull(response);
    assertEquals(status, response.getStatus());
    ErrorMessage errorMessage = (ErrorMessage) response.getEntity();
    assertEquals(errorCode, errorMessage.getErrorCode());
    assertEquals(message, errorMessage.getMessage());
  }
}
