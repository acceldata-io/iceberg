/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.source;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestRuntimeFilterFileBounds {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "dt", Types.DateType.get()),
          Types.NestedField.optional(4, "amount", Types.DecimalType.of(10, 2)));

  private static int fileCounter = 0;

  /** A file with bounds [lower, upper] for one column; null bounds mean "not recorded". */
  private static DataFile file(int fieldId, Object lower, Object upper) {
    return file(fieldId, lower, upper, 100L, 0L);
  }

  private static DataFile file(
      int fieldId, Object lower, Object upper, long valueCount, long nullCount) {
    Type type = SCHEMA.findType(fieldId);
    Map<Integer, ByteBuffer> lowerBounds = Maps.newHashMap();
    Map<Integer, ByteBuffer> upperBounds = Maps.newHashMap();
    if (lower != null) {
      lowerBounds.put(fieldId, Conversions.toByteBuffer(type, lower));
    }
    if (upper != null) {
      upperBounds.put(fieldId, Conversions.toByteBuffer(type, upper));
    }

    Metrics metrics =
        new Metrics(
            valueCount,
            null,
            ImmutableMap.of(fieldId, valueCount),
            ImmutableMap.of(fieldId, nullCount),
            null,
            lowerBounds,
            upperBounds);

    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("/path/to/file-" + (fileCounter++) + ".parquet")
        .withFileSizeInBytes(1024)
        .withMetrics(metrics)
        .build();
  }

  private static RuntimeFilterFileBounds bounds(Expression filter) {
    return new RuntimeFilterFileBounds(SCHEMA, filter, true);
  }

  private static List<Long> longs(long from, long to) {
    return LongStream.range(from, to).boxed().collect(Collectors.toList());
  }

  @Test
  public void testSmallInList() {
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("id", 5L, 50L, 500L));

    assertThat(bounds.mightMatch(file(1, 1L, 10L))).isTrue(); // contains 5
    assertThat(bounds.mightMatch(file(1, 11L, 49L))).isFalse(); // between 5 and 50
    assertThat(bounds.mightMatch(file(1, 50L, 50L))).isTrue(); // bound equals a value
    assertThat(bounds.mightMatch(file(1, 501L, 900L))).isFalse(); // above every value
    assertThat(bounds.mightMatch(file(1, 0L, 4L))).isFalse(); // below every value
  }

  @Test
  public void testLargeInListPrunesGapsBetweenValues() {
    // 1,000 even values in [0, 20000): a range check would keep every file in [0, 20000]; the
    // binary search only keeps files whose bounds contain one of the values
    List<Long> values =
        LongStream.range(0, 1000).map(i -> i * 20).boxed().collect(Collectors.toList());
    Collections.shuffle(values, new Random(7));
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("id", values.toArray()));

    assertThat(bounds.mightMatch(file(1, 21L, 39L))).isFalse(); // between 20 and 40
    assertThat(bounds.mightMatch(file(1, 21L, 40L))).isTrue();
    assertThat(bounds.mightMatch(file(1, 19981L, 19999L))).isFalse(); // after the last value
    assertThat(bounds.mightMatch(file(1, 0L, 0L))).isTrue();
  }

  @Test
  public void testMissingBoundsAreNotPruned() {
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("id", longs(1, 300).toArray()));

    assertThat(bounds.mightMatch(file(1, null, null))).isTrue();
    assertThat(bounds.mightMatch(file(1, 1000L, null))).isFalse(); // only lower: above all values
    assertThat(bounds.mightMatch(file(1, 100L, null))).isTrue();
    assertThat(bounds.mightMatch(file(1, null, 0L))).isFalse(); // only upper: below all values
    assertThat(bounds.mightMatch(file(1, null, 5L))).isTrue();
    // bounds recorded for another column only
    assertThat(bounds.mightMatch(file(2, "a", "z"))).isTrue();
  }

  @Test
  public void testAllNullColumnIsPruned() {
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("id", 1L, 2L, 3L));
    assertThat(bounds.mightMatch(file(1, null, null, 100L, 100L))).isFalse();
    assertThat(bounds.mightMatch(file(1, 1L, 1L, 100L, 99L))).isTrue();
  }

  @Test
  public void testSingleValueBecomesEquality() {
    // Iceberg binds IN with one value as EQ
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("id", 42L));
    assertThat(bounds.mightMatch(file(1, 1L, 41L))).isFalse();
    assertThat(bounds.mightMatch(file(1, 40L, 45L))).isTrue();
  }

  @Test
  public void testStrings() {
    RuntimeFilterFileBounds bounds = bounds(Expressions.in("data", "apple", "mango", "zebra"));
    assertThat(bounds.mightMatch(file(2, "b", "l"))).isFalse();
    assertThat(bounds.mightMatch(file(2, "b", "mz"))).isTrue();
    assertThat(bounds.mightMatch(file(2, "apple", "apple"))).isTrue();
    assertThat(bounds.mightMatch(file(2, "zebra0", "zz"))).isFalse();
  }

  @Test
  public void testDatesAndDecimals() {
    // literals are converted to the column type when bound (days since epoch / BigDecimal)
    RuntimeFilterFileBounds dates = bounds(Expressions.in("dt", "2024-01-05", "2024-03-01"));
    int jan1 = 19723; // 2024-01-01
    assertThat(dates.mightMatch(file(3, jan1, jan1 + 3))).isFalse();
    assertThat(dates.mightMatch(file(3, jan1, jan1 + 4))).isTrue();

    RuntimeFilterFileBounds amounts =
        bounds(Expressions.in("amount", new BigDecimal("1.50"), new BigDecimal("9.99")));
    assertThat(amounts.mightMatch(file(4, new BigDecimal("2.00"), new BigDecimal("9.98"))))
        .isFalse();
    assertThat(amounts.mightMatch(file(4, new BigDecimal("2.00"), new BigDecimal("9.99"))))
        .isTrue();
  }

  @Test
  public void testConjunctsAreCombined() {
    RuntimeFilterFileBounds bounds =
        bounds(
            Expressions.and(
                Expressions.in("id", longs(1, 300).toArray()), Expressions.in("data", "k1", "k2")));

    DataFile both = fileWithTwoColumns(1L, 10L, "k0", "k5");
    DataFile idOnly = fileWithTwoColumns(1L, 10L, "x", "y");
    DataFile dataOnly = fileWithTwoColumns(500L, 600L, "k0", "k5");
    assertThat(bounds.mightMatch(both)).isTrue();
    assertThat(bounds.mightMatch(idOnly)).isFalse();
    assertThat(bounds.mightMatch(dataOnly)).isFalse();
  }

  @Test
  public void testOtherPredicatesUseMetricsEvaluator() {
    RuntimeFilterFileBounds bounds =
        bounds(Expressions.and(Expressions.in("id", 5L, 7L), Expressions.greaterThan("data", "m")));
    assertThat(bounds.mightMatch(fileWithTwoColumns(1L, 10L, "a", "c"))).isFalse();
    assertThat(bounds.mightMatch(fileWithTwoColumns(1L, 10L, "a", "z"))).isTrue();
  }

  @Test
  public void testConstantFilters() {
    RuntimeFilterFileBounds bounds = bounds(Expressions.alwaysFalse());
    assertThat(bounds.mightMatch(file(1, 1L, 10L))).isFalse();

    RuntimeFilterFileBounds alwaysTrue = bounds(Expressions.alwaysTrue());
    assertThat(alwaysTrue.mightMatch(file(1, 1L, 10L))).isTrue();
  }

  private static DataFile fileWithTwoColumns(long idLow, long idHigh, String dLow, String dHigh) {
    Map<Integer, ByteBuffer> lower =
        ImmutableMap.of(
            1, Conversions.toByteBuffer(Types.LongType.get(), idLow),
            2, Conversions.toByteBuffer(Types.StringType.get(), dLow));
    Map<Integer, ByteBuffer> upper =
        ImmutableMap.of(
            1, Conversions.toByteBuffer(Types.LongType.get(), idHigh),
            2, Conversions.toByteBuffer(Types.StringType.get(), dHigh));
    Metrics metrics =
        new Metrics(
            100L,
            null,
            ImmutableMap.of(1, 100L, 2, 100L),
            ImmutableMap.of(1, 0L, 2, 0L),
            null,
            lower,
            upper);
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("/path/to/file-" + (fileCounter++) + ".parquet")
        .withFileSizeInBytes(1024)
        .withMetrics(metrics)
        .build();
  }
}
