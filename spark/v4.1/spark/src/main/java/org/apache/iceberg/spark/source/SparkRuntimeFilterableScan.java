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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Scan;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.SparkV2Filters;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.SupportsRuntimeV2Filtering;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

abstract class SparkRuntimeFilterableScan extends SparkPartitioningAwareScan<PartitionScanTask>
    implements SupportsRuntimeV2Filtering {

  private static final Logger LOG = LoggerFactory.getLogger(SparkRuntimeFilterableScan.class);

  // column types whose lower/upper bounds can be used to prune files with IN/range predicates;
  // FLOAT/DOUBLE are excluded because Spark joins treat NaN = NaN as a match, while bounds and
  // Iceberg IN predicates exclude NaN
  private static final Set<Type.TypeID> FILE_METRICS_FILTERABLE_TYPES =
      ImmutableSet.of(
          Type.TypeID.INTEGER,
          Type.TypeID.LONG,
          Type.TypeID.DECIMAL,
          Type.TypeID.DATE,
          Type.TypeID.TIME,
          Type.TypeID.TIMESTAMP,
          Type.TypeID.TIMESTAMP_NANO,
          Type.TypeID.STRING);

  private final List<Expression> runtimeFilters;
  private final boolean fileMetricsFilteringEnabled;
  private final long fileMetricsMinScanSize;
  private final int fileMetricsMaxOverlapPercent;
  private Set<Integer> fileLevelFieldIds = null; // lazily computed from the planned tasks

  protected SparkRuntimeFilterableScan(
      SparkSession spark,
      Table table,
      Schema schema,
      Scan<?, ? extends ScanTask, ? extends ScanTaskGroup<?>> scan,
      SparkReadConf readConf,
      Schema projection,
      List<Expression> filters,
      Supplier<ScanReport> scanReportSupplier) {
    super(spark, table, schema, scan, readConf, projection, filters, scanReportSupplier);
    this.runtimeFilters = Lists.newArrayList();
    this.fileMetricsFilteringEnabled = readConf.runtimeFilterFileMetricsEnabled();
    this.fileMetricsMinScanSize = readConf.runtimeFilterFileMetricsMinScanSize();
    this.fileMetricsMaxOverlapPercent = readConf.runtimeFilterFileMetricsMaxOverlapPercent();
  }

  @Override
  protected Class<PartitionScanTask> taskJavaClass() {
    return PartitionScanTask.class;
  }

  @Override
  public NamedReference[] filterAttributes() {
    Set<Integer> filterFieldIds = partitionSourceFieldIds();

    if (fileMetricsFilteringEnabled) {
      filterFieldIds.addAll(fileLevelFieldIds());
    }

    // the optimizer will look for an equality condition with filter attributes in a join
    // as the scan has been already planned, filtering can only be done on projected attributes
    // that's why only partition source fields (and, if enabled, columns with file bounds) that are
    // part of the read schema can be reported
    return toNamedReferences(filterFieldIds);
  }

  /**
   * Returns the filter attributes that prune only by file bounds, not by partition values.
   *
   * <p>Spark versions that know this method (it overrides a default method of {@link
   * SupportsRuntimeV2Filtering} in Spark builds that have it) use runtime filters on these
   * attributes only when the filter can reuse a broadcast, instead of running the filtering side a
   * second time. Other Spark versions do not call it.
   */
  public NamedReference[] fileLevelFilterAttributes() {
    if (!fileMetricsFilteringEnabled) {
      return new NamedReference[0];
    }

    return toNamedReferences(fileLevelFieldIds());
  }

  private Set<Integer> partitionSourceFieldIds() {
    Set<Integer> fieldIds = Sets.newLinkedHashSet();
    for (PartitionSpec spec : specs()) {
      for (PartitionField field : spec.fields()) {
        fieldIds.add(field.sourceId());
      }
    }

    return fieldIds;
  }

  private NamedReference[] toNamedReferences(Set<Integer> fieldIds) {
    Map<Integer, String> quotedNameById = SparkSchemaUtil.indexQuotedNameById(projection());
    return fieldIds.stream()
        .filter(fieldId -> projection().findField(fieldId) != null)
        .map(fieldId -> Spark3Util.toNamedReference(quotedNameById.get(fieldId)))
        .toArray(NamedReference[]::new);
  }

  /**
   * Projected columns, other than partition sources, that are worth filtering by file bounds: the
   * scan reads at least the configured minimum size and its files are clustered on the column.
   */
  private synchronized Set<Integer> fileLevelFieldIds() {
    if (fileLevelFieldIds == null) {
      this.fileLevelFieldIds = computeFileLevelFieldIds();
    }

    return fileLevelFieldIds;
  }

  private Set<Integer> computeFileLevelFieldIds() {
    Set<Integer> candidates = projectedFieldIdsWithBounds();
    candidates.removeAll(partitionSourceFieldIds());
    if (candidates.isEmpty()) {
      return ImmutableSet.of();
    }

    Map<String, ContentFile<?>> filesByLocation = Maps.newLinkedHashMap();
    for (PartitionScanTask task : tasks()) {
      if (task.isFileScanTask()) {
        DataFile file = task.asFileScanTask().file();
        filesByLocation.putIfAbsent(file.location(), file);
      }
    }

    long scanBytes =
        filesByLocation.values().stream().mapToLong(ContentFile::fileSizeInBytes).sum();
    if (scanBytes < fileMetricsMinScanSize) {
      LOG.info(
          "Not filtering {} by file metrics at runtime: scan of {} file(s) reads {} bytes, "
              + "below the minimum of {}",
          table().name(),
          filesByLocation.size(),
          scanBytes,
          fileMetricsMinScanSize);
      return ImmutableSet.of();
    }

    Set<Integer> clustered = Sets.newLinkedHashSet();
    List<String> described = Lists.newArrayList();
    for (int fieldId : candidates) {
      Types.NestedField field = schema().findField(fieldId);
      double overlap =
          FileClustering.averageOverlap(filesByLocation.values(), fieldId, field.type());
      boolean offered = overlap * 100 <= fileMetricsMaxOverlapPercent;
      if (offered) {
        clustered.add(fieldId);
      }

      described.add(
          field.name() + "=" + FileClustering.describe(overlap) + (offered ? "" : " (skipped)"));
    }

    LOG.info(
        "File-metrics runtime filtering for {} ({} file(s), {} bytes): average file overlap {}",
        table().name(),
        filesByLocation.size(),
        scanBytes,
        String.join(", ", described));

    return clustered;
  }

  private Set<Integer> projectedFieldIdsWithBounds() {
    return projectedFieldIdsWithBounds(table(), schema(), projection());
  }

  /**
   * Returns the IDs of projected top-level columns whose lower/upper bounds are kept in data file
   * metadata under the table's current metrics config, and whose type can be pruned with IN/range
   * predicates.
   *
   * <p>This decides which columns are offered to Spark for runtime filtering and which column stats
   * the scan loads. Pruning itself is conservative: a file written without bounds for the column is
   * never pruned.
   */
  static Set<Integer> projectedFieldIdsWithBounds(Table table, Schema schema, Schema projection) {
    MetricsConfig metricsConfig = MetricsConfig.forTable(table);
    Set<Integer> fieldIds = Sets.newLinkedHashSet();

    for (Types.NestedField field : projection.columns()) {
      if (MetadataColumns.isMetadataColumn(field.fieldId())
          || !FILE_METRICS_FILTERABLE_TYPES.contains(field.type().typeId())) {
        continue;
      }

      String name = schema.findColumnName(field.fieldId());
      if (name != null && keepsBounds(metricsConfig.columnMode(name))) {
        fieldIds.add(field.fieldId());
      }
    }

    return fieldIds;
  }

  private static boolean keepsBounds(MetricsModes.MetricsMode mode) {
    return mode instanceof MetricsModes.Full || mode instanceof MetricsModes.Truncate;
  }

  @Override
  public void filter(Predicate[] predicates) {
    Expression runtimeFilter = convertRuntimePredicates(predicates);

    if (runtimeFilter != Expressions.alwaysTrue()) {
      Map<Integer, Evaluator> evaluatorsBySpecId = Maps.newHashMap();

      for (PartitionSpec spec : specs()) {
        Expression inclusiveExpr =
            Projections.inclusive(spec, caseSensitive()).project(runtimeFilter);
        Evaluator inclusive = new Evaluator(spec.partitionType(), inclusiveExpr);
        evaluatorsBySpecId.put(spec.specId(), inclusive);
      }

      RuntimeFilterFileBounds fileBounds = fileBounds(runtimeFilter);

      List<PartitionScanTask> filteredTasks = Lists.newArrayList();
      int prunedByPartition = 0;
      int prunedByFileMetrics = 0;

      for (PartitionScanTask task : tasks()) {
        Evaluator evaluator = evaluatorsBySpecId.get(task.spec().specId());
        if (!evaluator.eval(task.partition())) {
          prunedByPartition += 1;
        } else if (fileBounds != null
            && task.isFileScanTask()
            && !fileBounds.mightMatch(task.asFileScanTask().file())) {
          prunedByFileMetrics += 1;
        } else {
          filteredTasks.add(task);
        }
      }

      LOG.info(
          "{} of {} task(s) for table {} matched runtime filter `{}` "
              + "({} pruned by partition values, {} pruned by file metrics)",
          filteredTasks.size(),
          tasks().size(),
          table().name(),
          ExpressionUtil.toSanitizedString(runtimeFilter),
          prunedByPartition,
          prunedByFileMetrics);

      // don't invalidate tasks if the runtime filter had no effect to avoid planning splits again
      if (filteredTasks.size() < tasks().size()) {
        resetTasks(filteredTasks);
      }

      // save the evaluated filter for equals/hashCode
      runtimeFilters.add(runtimeFilter);
    }
  }

  private RuntimeFilterFileBounds fileBounds(Expression runtimeFilter) {
    if (!fileMetricsFilteringEnabled) {
      return null;
    }

    try {
      return new RuntimeFilterFileBounds(schema(), runtimeFilter, caseSensitive());
    } catch (ValidationException e) {
      LOG.warn(
          "Failed to bind runtime filter `{}` for file metrics evaluation, skipping",
          ExpressionUtil.toSanitizedString(runtimeFilter),
          e);
      return null;
    }
  }

  protected Map<String, DeleteFileSet> rewritableDeletes(boolean forDVs) {
    Map<String, DeleteFileSet> rewritableDeletes = Maps.newHashMap();

    for (ScanTask task : tasks()) {
      FileScanTask fileScanTask = task.asFileScanTask();
      for (DeleteFile deleteFile : fileScanTask.deletes()) {
        if (shouldRewrite(deleteFile, forDVs)) {
          rewritableDeletes
              .computeIfAbsent(fileScanTask.file().location(), ignored -> DeleteFileSet.create())
              .add(deleteFile);
        }
      }
    }

    return rewritableDeletes;
  }

  // for DVs all position deletes must be rewritten
  // for position deletes, only file-scoped deletes must be rewritten
  private boolean shouldRewrite(DeleteFile deleteFile, boolean forDVs) {
    if (forDVs) {
      return deleteFile.content() != FileContent.EQUALITY_DELETES;
    }

    return ContentFileUtil.isFileScoped(deleteFile);
  }

  // at this moment, Spark can only pass IN filters for a single attribute
  // if there are multiple filter attributes, Spark will pass two separate IN filters
  private Expression convertRuntimePredicates(Predicate[] predicates) {
    Expression filter = Expressions.alwaysTrue();

    for (Predicate predicate : predicates) {
      Expression expr = SparkV2Filters.convert(predicate);
      if (expr != null) {
        try {
          Binder.bind(projection().asStruct(), expr, caseSensitive());
          filter = Expressions.and(filter, expr);
        } catch (ValidationException e) {
          LOG.warn("Failed to bind {} to expected schema, skipping runtime filter", expr, e);
        }
      } else {
        LOG.warn("Unsupported runtime filter {}", predicate);
      }
    }

    return filter;
  }

  protected String runtimeFiltersDesc() {
    return Spark3Util.describe(runtimeFilters);
  }
}
