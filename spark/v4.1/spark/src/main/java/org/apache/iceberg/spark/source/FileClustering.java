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

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;

/**
 * Measures how well a set of data files is clustered on a column, using the files' column bounds.
 *
 * <p>The measure is the average overlap: for each file, the fraction of files whose [lower, upper]
 * range intersects its own, averaged over all files. It approximates the fraction of files a
 * runtime filter with a single matching value must still read. Files sorted on the column score
 * close to 1/n; files whose ranges each span the whole domain score 1.
 *
 * <p>A file without a lower or upper bound for the column is assumed to overlap every file. A file
 * whose values are all null overlaps no other file, since an IN filter never matches null.
 */
class FileClustering {

  private FileClustering() {}

  static double averageOverlap(Collection<? extends ContentFile<?>> files, int fieldId, Type type) {
    int total = files.size();
    if (total == 0) {
      return 1.0;
    }

    @SuppressWarnings("unchecked")
    Comparator<Object> comparator =
        (Comparator<Object>) Comparators.forType(type.asPrimitiveType());

    List<Object[]> ranges = Lists.newArrayListWithExpectedSize(total);
    int unbounded = 0;
    int allNull = 0;

    for (ContentFile<?> file : files) {
      if (containsNullsOnly(file, fieldId)) {
        allNull += 1;
        continue;
      }

      Object lower = bound(file.lowerBounds(), fieldId, type);
      Object upper = bound(file.upperBounds(), fieldId, type);
      if (lower == null || upper == null) {
        unbounded += 1;
      } else {
        ranges.add(new Object[] {lower, upper});
      }
    }

    int bounded = ranges.size();
    Object[] lowers = ranges.stream().map(r -> r[0]).sorted(comparator).toArray();
    Object[] uppers = ranges.stream().map(r -> r[1]).sorted(comparator).toArray();

    double sum = 0;
    for (Object[] range : ranges) {
      // files that do not intersect [lo, hi]: those starting after hi or ending before lo
      int startAfter = bounded - firstAbove(lowers, range[1], comparator);
      int endBefore = firstNotBelow(uppers, range[0], comparator);
      sum += unbounded + bounded - startAfter - endBefore;
    }

    sum += (double) unbounded * total; // a file without bounds overlaps every file
    sum += allNull; // an all-null file only overlaps itself

    return sum / ((double) total * total);
  }

  private static boolean containsNullsOnly(ContentFile<?> file, int fieldId) {
    Map<Integer, Long> valueCounts = file.valueCounts();
    Map<Integer, Long> nullCounts = file.nullValueCounts();
    if (valueCounts == null || nullCounts == null) {
      return false;
    }

    Long valueCount = valueCounts.get(fieldId);
    Long nullCount = nullCounts.get(fieldId);
    return valueCount != null && nullCount != null && valueCount.equals(nullCount);
  }

  private static Object bound(Map<Integer, ByteBuffer> bounds, int fieldId, Type type) {
    if (bounds == null) {
      return null;
    }

    ByteBuffer buffer = bounds.get(fieldId);
    return buffer == null ? null : Conversions.fromByteBuffer(type, buffer);
  }

  // index of the first element > value
  private static int firstAbove(Object[] sorted, Object value, Comparator<Object> comparator) {
    int lo = 0;
    int hi = sorted.length;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (comparator.compare(sorted[mid], value) <= 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }

    return lo;
  }

  // index of the first element >= value
  private static int firstNotBelow(Object[] sorted, Object value, Comparator<Object> comparator) {
    int lo = 0;
    int hi = sorted.length;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (comparator.compare(sorted[mid], value) < 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }

    return lo;
  }

  static String describe(double overlap) {
    return String.format("%.1f%%", overlap * 100);
  }
}
