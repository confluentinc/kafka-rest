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

package io.confluent.kafkarest.exceptions;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafkarest.Errors;
import io.confluent.rest.exceptions.KafkaExceptionMapper;
import io.confluent.rest.exceptions.RestException;
import jakarta.ws.rs.core.Response.Status;
import java.io.InterruptedIOException;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import javax.net.ssl.SSLException;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Works out why a schema-aware (de)serialization failed, so that callers can answer with a status
 * and message that say what went wrong instead of one catch-all code.
 *
 * <p>The Schema Registry serializers and deserializers wrap most failures in a {@link
 * org.apache.kafka.common.errors.SerializationException}, which leaves the reason in its cause
 * chain:
 *
 * <ul>
 *   <li>Schema Registry answered with an error ({@link RestClientException}): 401 and 403 are
 *       credential and permission problems, 429 is throttling, 408 and 5xx mean Schema Registry
 *       failed, and any other 4xx (unknown subject or schema, incompatible or invalid schema) is a
 *       problem with the request.
 *   <li>Schema Registry could not be reached at all: a connection, DNS, TLS or timeout error.
 *   <li>A data contract rule failed: the chain holds a {@code Rule failed: <name>} message and the
 *       rule's {@code RuleException}.
 *   <li>The data does not match the schema (for example an Avro type error or a JSON Schema
 *       validation report), or a consumed record is not in the expected format.
 * </ul>
 *
 * <p>The first two are not the client's fault and get their own status; the others are problems
 * with the request or the record, answered with a 422 that names the cause.
 */
public final class SerializationErrors {

  private static final Logger log = LoggerFactory.getLogger(SerializationErrors.class);

  public static final String SCHEMA_REGISTRY_UNAVAILABLE_MESSAGE =
      "Schema Registry is unavailable or failed to handle the request. Try again later.";

  private static final int UNPROCESSABLE_ENTITY = 422;
  private static final int MAX_CAUSE_DEPTH = 16;
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");

  private SerializationErrors() {}

  /**
   * Returns the exception to answer with when {@code error} is not the request's fault: Schema
   * Registry rejected the credentials (401) or the operation (403), throttled the request (429), or
   * could not be reached or failed (408, 5xx, connection errors). The last case is logged, as it
   * needs an operator, and its details are kept out of the response.
   *
   * <p>Returns empty when the failure is about the request itself, such as an unknown subject or
   * schema, an incompatible or invalid schema, a failed rule, or data that does not match the
   * schema.
   *
   * @param message what was being done, used as the message for 401, 403 and 429
   */
  public static Optional<RestException> schemaRegistryFailure(Throwable error, String message) {
    for (Throwable cause : causeChain(error)) {
      if (cause instanceof RestClientException) {
        return fromRestClientException((RestClientException) cause, error, message);
      }
      if (isConnectionFailure(cause)) {
        return Optional.of(unavailable(error, message));
      }
    }
    return Optional.empty();
  }

  /**
   * Maps any (de)serialization failure to the exception to answer with: one of {@link
   * #schemaRegistryFailure}, or else a 422 with {@link Errors#SERIALIZATION_EXCEPTION_ERROR_CODE}
   * that carries the messages of the whole cause chain.
   */
  public static RestException toRestException(Throwable error) {
    String message = describe(error);
    return schemaRegistryFailure(error, message)
        .orElseGet(
            () ->
                new RestException(
                    message,
                    UNPROCESSABLE_ENTITY,
                    Errors.SERIALIZATION_EXCEPTION_ERROR_CODE,
                    error));
  }

  /**
   * Like {@link #toRestException}, for v3 produce, whose per-record {@code error_code} is the HTTP
   * status for a request problem: those stay the {@link Errors#messageSerializationException} that
   * v3 has always answered with, and only Schema Registry failures change.
   */
  public static RuntimeException toProduceException(Throwable error) {
    String message = describe(error);
    return schemaRegistryFailure(error, message)
        .<RuntimeException>map(e -> e)
        .orElseGet(() -> Errors.messageSerializationException(message));
  }

  /**
   * Joins the messages of {@code error} and its causes into one line, skipping a message that only
   * repeats the one before it. The Schema Registry serializers put the useful part in the cause
   * ("Error serializing Avro message" says nothing about which rule failed or what Schema Registry
   * answered), and streaming responses keep only the first line of a message.
   */
  public static String describe(Throwable error) {
    List<String> parts = new ArrayList<>();
    for (Throwable cause : causeChain(error)) {
      String message = cause.getMessage();
      if (message == null || message.isBlank()) {
        continue;
      }
      String firstLine = message.strip().lines().findFirst().orElse("").strip();
      if (!parts.isEmpty() && parts.get(parts.size() - 1).contains(firstLine)) {
        // new SerializationException(cause) repeats cause.toString() as its own message.
        continue;
      }
      parts.add(WHITESPACE.matcher(message).replaceAll(" ").strip());
    }
    if (parts.isEmpty()) {
      return error.getClass().getSimpleName();
    }
    StringBuilder joined = new StringBuilder(parts.get(0));
    for (String part : parts.subList(1, parts.size())) {
      int end = joined.length() - 1;
      if (joined.charAt(end) == '.') {
        joined.setLength(end);
      }
      joined.append(": ").append(part);
    }
    return joined.toString();
  }

  private static Optional<RestException> fromRestClientException(
      RestClientException restClientException, Throwable error, String message) {
    int status = restClientException.getStatus();
    if (status == Status.UNAUTHORIZED.getStatusCode()) {
      return Optional.of(
          new RestException(
              message, status, Errors.KAFKA_AUTHENTICATION_ERROR_CODE, restClientException));
    }
    if (status == Status.FORBIDDEN.getStatusCode()
        || restClientException.getErrorCode() == Errors.KAFKA_AUTHORIZATION_ERROR_CODE) {
      return Optional.of(
          new RestException(
              message,
              Status.FORBIDDEN.getStatusCode(),
              Errors.KAFKA_AUTHORIZATION_ERROR_CODE,
              restClientException));
    }
    if (status == Status.TOO_MANY_REQUESTS.getStatusCode()) {
      return Optional.of(
          new RestException(
              message,
              status,
              KafkaExceptionMapper.TOO_MANY_REQUESTS_ERROR_CODE,
              restClientException));
    }
    if (status == Status.REQUEST_TIMEOUT.getStatusCode() || status >= 500) {
      return Optional.of(unavailable(error, message));
    }
    return Optional.empty();
  }

  private static boolean isConnectionFailure(Throwable cause) {
    // ConnectException and NoRouteToHostException are SocketExceptions; SocketTimeoutException is
    // an InterruptedIOException. Newer Schema Registry clients already turn 5xx answers into a
    // TimeoutException or DisconnectException, both RetriableExceptions.
    return cause instanceof SocketException
        || cause instanceof UnknownHostException
        || cause instanceof InterruptedIOException
        || cause instanceof SSLException
        || cause instanceof RetriableException;
  }

  private static RestException unavailable(Throwable error, String message) {
    log.error("Schema Registry request failed: {}", message, error);
    return new RestException(
        SCHEMA_REGISTRY_UNAVAILABLE_MESSAGE,
        Status.INTERNAL_SERVER_ERROR.getStatusCode(),
        Errors.KAFKA_RETRIABLE_ERROR_ERROR_CODE,
        error);
  }

  private static List<Throwable> causeChain(Throwable error) {
    List<Throwable> chain = new ArrayList<>();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error;
        cause != null && chain.size() < MAX_CAUSE_DEPTH && seen.add(cause);
        cause = cause.getCause()) {
      chain.add(cause);
    }
    return chain;
  }
}
