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
import static org.assertj.core.api.Assertions.within;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestFileClustering {

  private static final int ID = 1;
  private static final Type LONG = Types.LongType.get();

  private static int fileCounter = 0;

  private static DataFile file(Long lower, Long upper) {
    return file(lower, upper, 100L, 0L);
  }

  private static DataFile file(Long lower, Long upper, long valueCount, long nullCount) {
    Map<Integer, ByteBuffer> lowerBounds = Maps.newHashMap();
    Map<Integer, ByteBuffer> upperBounds = Maps.newHashMap();
    if (lower != null) {
      lowerBounds.put(ID, Conversions.toByteBuffer(LONG, lower));
    }
    if (upper != null) {
      upperBounds.put(ID, Conversions.toByteBuffer(LONG, upper));
    }

    Metrics metrics =
        new Metrics(
            valueCount,
            null,
            ImmutableMap.of(ID, valueCount),
            ImmutableMap.of(ID, nullCount),
            null,
            lowerBounds,
            upperBounds);
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("/path/to/file-" + (fileCounter++) + ".parquet")
        .withFileSizeInBytes(1024)
        .withMetrics(metrics)
        .build();
  }

  private static double overlap(List<DataFile> files) {
    return FileClustering.averageOverlap(files, ID, LONG);
  }

  @Test
  public void testSortedFiles() {
    List<DataFile> files = Lists.newArrayList();
    for (long i = 0; i < 10; i++) {
      files.add(file(i * 100, i * 100 + 99));
    }

    // each file only overlaps itself
    assertThat(overlap(files)).isCloseTo(0.1, within(1e-9));
  }

  @Test
  public void testSharedBoundaryCountsAsOverlap() {
    // [0, 10] and [10, 20] share the value 10
    assertThat(overlap(ImmutableList.of(file(0L, 10L), file(10L, 20L))))
        .isCloseTo(1.0, within(1e-9));
  }

  @Test
  public void testUnclusteredFiles() {
    List<DataFile> files = Lists.newArrayList();
    for (long i = 0; i < 10; i++) {
      files.add(file(i, 1000 - i));
    }

    assertThat(overlap(files)).isCloseTo(1.0, within(1e-9));
  }

  @Test
  public void testPartiallyOverlappingFiles() {
    // [0, 10], [5, 15], [20, 30]: the first two overlap each other, the third only itself
    double expected = (2 + 2 + 1) / 9.0;
    assertThat(overlap(ImmutableList.of(file(0L, 10L), file(5L, 15L), file(20L, 30L))))
        .isCloseTo(expected, within(1e-9));
  }

  @Test
  public void testFilesWithoutBoundsOverlapEverything() {
    // two disjoint files plus one without bounds: each bounded file overlaps itself and the
    // unbounded one, the unbounded one overlaps all three
    double expected = (2 + 2 + 3) / 9.0;
    assertThat(overlap(ImmutableList.of(file(0L, 10L), file(20L, 30L), file(null, null))))
        .isCloseTo(expected, within(1e-9));
    assertThat(overlap(ImmutableList.of(file(0L, null), file(null, 30L))))
        .isCloseTo(1.0, within(1e-9));
  }

  @Test
  public void testAllNullFilesOnlyOverlapThemselves() {
    double expected = (1 + 1 + 1) / 9.0;
    assertThat(
            overlap(ImmutableList.of(file(0L, 10L), file(20L, 30L), file(null, null, 100L, 100L))))
        .isCloseTo(expected, within(1e-9));
  }

  @Test
  public void testNoFiles() {
    assertThat(overlap(ImmutableList.of())).isEqualTo(1.0);
  }
}
