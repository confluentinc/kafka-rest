/*
 * Copyright 2021 Confluent Inc.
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

import io.confluent.rest.RestConfig;
import io.confluent.rest.entities.ErrorMessage;
import io.confluent.rest.exceptions.KafkaExceptionMapper;
import io.confluent.rest.exceptions.RestException;
import jakarta.ws.rs.core.Response;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.errors.SerializationException;

public final class KafkaRestExceptionMapper extends KafkaExceptionMapper {

  public KafkaRestExceptionMapper(final RestConfig restConfig) {
    super(restConfig);
  }

  @Override
  public Response toResponse(Throwable exception) {
    // Async produce and consume paths hand us the error wrapped, as KafkaExceptionMapper expects.
    Throwable cause = exception;
    if ((cause instanceof CompletionException || cause instanceof ExecutionException)
        && cause.getCause() != null) {
      cause = cause.getCause();
    }
    if (cause instanceof SerializationException) {
      // Used to be a 408 for every cause (CPKAFKA-3412, KNET-12177). See SerializationErrors for
      // what each cause maps to.
      return getResponse(SerializationErrors.toRestException(cause));
    } else {
      return super.toResponse(exception);
    }
  }

  private static Response getResponse(RestException exception) {
    ErrorMessage errorMessage = new ErrorMessage(exception.getErrorCode(), exception.getMessage());
    return Response.status(exception.getStatus()).entity(errorMessage).build();
  }
}
