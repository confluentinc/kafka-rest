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

package io.confluent.kafkarest.entities;

import com.google.auto.value.AutoValue;
import jakarta.annotation.Nullable;

@AutoValue
public abstract class ConsumerInstanceConfig {

  /** The {@link #getKeyFormat()} that decodes keys as UTF-8 strings. */
  public static final String KEY_FORMAT_STRING = "string";

  ConsumerInstanceConfig() {}

  @Nullable
  public abstract String getId();

  @Nullable
  public abstract String getName();

  public abstract EmbeddedFormat getFormat();

  @Nullable
  public abstract String getAutoOffsetReset();

  @Nullable
  public abstract String getAutoCommitEnable();

  @Nullable
  public abstract Integer getResponseMinBytes();

  @Nullable
  public abstract Integer getRequestWaitMs();

  /** How keys are decoded instead of {@link #getFormat()}; null decodes them like values. */
  @Nullable
  public abstract String getKeyFormat();

  public static ConsumerInstanceConfig create(EmbeddedFormat format) {
    return create(
        /* id= */ null,
        /* name= */ null,
        format,
        /* autoOffsetReset= */ null,
        /* autoCommitEnable= */ null,
        /* responseMinBytes= */ null,
        /* requestWaitMs= */ null,
        /* keyFormat= */ null);
  }

  public static ConsumerInstanceConfig create(
      @Nullable String id,
      @Nullable String name,
      EmbeddedFormat format,
      @Nullable String autoOffsetReset,
      @Nullable String autoCommitEnable,
      @Nullable Integer responseMinBytes,
      @Nullable Integer requestWaitMs,
      @Nullable String keyFormat) {
    return new AutoValue_ConsumerInstanceConfig(
        id,
        name,
        format,
        autoOffsetReset,
        autoCommitEnable,
        responseMinBytes,
        requestWaitMs,
        keyFormat);
  }
}
