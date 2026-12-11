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
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.BoundLiteralPredicate;
import org.apache.iceberg.expressions.BoundReference;
import org.apache.iceberg.expressions.BoundSetPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;

/**
 * Decides whether a data file might contain rows matching a runtime filter, using the file's column
 * bounds.
 *
 * <p>Runtime filters from joins are IN lists that can hold thousands of values. {@link
 * InclusiveMetricsEvaluator} gives up on IN lists with more than 200 values, and widening such a
 * list to [min, max] usually covers every file. Instead, each top-level IN (or EQ) conjunct on a
 * column is kept as a sorted array of values, and a file can be skipped when no value falls inside
 * its [lower, upper] bounds. That check is a binary search, so it costs O(log n) per file.
 *
 * <p>All other conjuncts go to {@link InclusiveMetricsEvaluator}. Every check is inclusive: a file
 * with missing bounds is never skipped.
 */
class RuntimeFilterFileBounds {

  private final boolean alwaysFalse;
  private final List<ValueSet> valueSets;
  private final InclusiveMetricsEvaluator residualEvaluator;

  RuntimeFilterFileBounds(Schema schema, Expression filter, boolean caseSensitive) {
    List<Expression> residuals = Lists.newArrayList();
    List<ValueSet> sets = Lists.newArrayList();
    boolean isAlwaysFalse = false;

    for (Expression conjunct : conjuncts(filter)) {
      Expression bound = Binder.bind(schema.asStruct(), conjunct, caseSensitive);
      ValueSet set = ValueSet.from(bound);
      if (bound.op() == Expression.Operation.FALSE) {
        isAlwaysFalse = true;
      } else if (set != null) {
        sets.add(set);
      } else if (bound.op() != Expression.Operation.TRUE) {
        residuals.add(conjunct);
      }
    }

    this.alwaysFalse = isAlwaysFalse;
    this.valueSets = sets;
    this.residualEvaluator =
        residuals.isEmpty()
            ? null
            : new InclusiveMetricsEvaluator(
                schema,
                residuals.stream().reduce(Expressions.alwaysTrue(), Expressions::and),
                caseSensitive);
  }

  /** Returns false only if the file certainly has no rows matching the filter. */
  boolean mightMatch(ContentFile<?> file) {
    if (alwaysFalse) {
      return false;
    }

    for (ValueSet set : valueSets) {
      if (!set.mightMatch(file)) {
        return false;
      }
    }

    return residualEvaluator == null || residualEvaluator.eval(file);
  }

  private static List<Expression> conjuncts(Expression expr) {
    List<Expression> result = Lists.newArrayList();
    addConjuncts(expr, result);
    return result;
  }

  private static void addConjuncts(Expression expr, List<Expression> result) {
    if (expr instanceof And) {
      addConjuncts(((And) expr).left(), result);
      addConjuncts(((And) expr).right(), result);
    } else {
      result.add(expr);
    }
  }

  /** The sorted, non-null values of an IN or EQ predicate on a column. */
  private static class ValueSet {
    private final int fieldId;
    private final Type type;
    private final Comparator<Object> comparator;
    private final Object[] sortedValues;

    private ValueSet(int fieldId, Type type, Comparator<Object> comparator, Object[] values) {
      this.fieldId = fieldId;
      this.type = type;
      this.comparator = comparator;
      this.sortedValues = values;
    }

    @SuppressWarnings("unchecked")
    static ValueSet from(Expression bound) {
      List<Object> values;
      BoundReference<?> ref;

      if (bound instanceof BoundSetPredicate
          && bound.op() == Expression.Operation.IN
          && ((BoundSetPredicate<?>) bound).term() instanceof BoundReference) {
        BoundSetPredicate<?> pred = (BoundSetPredicate<?>) bound;
        ref = (BoundReference<?>) pred.term();
        values = Lists.newArrayList(pred.literalSet());
      } else if (bound instanceof BoundLiteralPredicate
          && bound.op() == Expression.Operation.EQ
          && ((BoundLiteralPredicate<?>) bound).term() instanceof BoundReference) {
        BoundLiteralPredicate<?> pred = (BoundLiteralPredicate<?>) bound;
        ref = (BoundReference<?>) pred.term();
        values = Lists.newArrayList(pred.literal().value());
      } else {
        return null;
      }

      if (!ref.type().isPrimitiveType()) {
        return null;
      }

      Comparator<Object> comparator =
          (Comparator<Object>) Comparators.forType(ref.type().asPrimitiveType());
      values.removeIf(Objects::isNull);
      Object[] sorted = values.toArray();
      Arrays.sort(sorted, comparator);
      return new ValueSet(ref.fieldId(), ref.type(), comparator, sorted);
    }

    boolean mightMatch(ContentFile<?> file) {
      if (sortedValues.length == 0) {
        return false; // IN () never matches
      }

      if (containsNullsOnly(file)) {
        return false; // IN never matches null
      }

      Object lower = bound(file.lowerBounds());
      Object upper = bound(file.upperBounds());

      // first value >= lower (all values when the lower bound is unknown)
      int idx = lower == null ? 0 : firstNotBelow(lower);
      if (idx == sortedValues.length) {
        return false;
      }

      return upper == null || comparator.compare(sortedValues[idx], upper) <= 0;
    }

    private boolean containsNullsOnly(ContentFile<?> file) {
      Map<Integer, Long> valueCounts = file.valueCounts();
      Map<Integer, Long> nullCounts = file.nullValueCounts();
      if (valueCounts == null || nullCounts == null) {
        return false;
      }

      Long valueCount = valueCounts.get(fieldId);
      Long nullCount = nullCounts.get(fieldId);
      return valueCount != null && nullCount != null && valueCount.equals(nullCount);
    }

    private Object bound(Map<Integer, ByteBuffer> bounds) {
      if (bounds == null) {
        return null;
      }

      ByteBuffer buffer = bounds.get(fieldId);
      return buffer == null ? null : Conversions.fromByteBuffer(type, buffer);
    }

    private int firstNotBelow(Object lower) {
      int lo = 0;
      int hi = sortedValues.length;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (comparator.compare(sortedValues[mid], lower) < 0) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }

      return lo;
    }
  }
}
