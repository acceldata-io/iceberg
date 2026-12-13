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

import static org.apache.iceberg.PlanningMode.DISTRIBUTED;
import static org.apache.iceberg.PlanningMode.LOCAL;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.expr;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Parameter;
import org.apache.iceberg.ParameterizedTestExtension;
import org.apache.iceberg.Parameters;
import org.apache.iceberg.PlanningMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.SparkWriteOptions;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runtime filtering on non-partition columns using per-file column bounds
 * (spark.sql.iceberg.runtime-filter.file-metrics.enabled).
 */
@ExtendWith(ParameterizedTestExtension.class)
public class TestRuntimeFilteringFileMetrics extends TestBaseWithCatalog {

  // the test tables are tiny, so the minimum scan size is disabled
  private static final Map<String, String> FILE_METRICS_ON =
      ImmutableMap.of(
          SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
          "true",
          SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
          "0");

  @Parameters(name = "catalogName = {0}, implementation = {1}, config = {2}, planningMode = {3}")
  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HADOOP.catalogName(),
        SparkCatalogConfig.HADOOP.implementation(),
        SparkCatalogConfig.HADOOP.properties(),
        LOCAL
      },
      {
        SparkCatalogConfig.HADOOP.catalogName(),
        SparkCatalogConfig.HADOOP.implementation(),
        SparkCatalogConfig.HADOOP.properties(),
        DISTRIBUTED
      }
    };
  }

  @Parameter(index = 3)
  private PlanningMode planningMode;

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS dim");
  }

  @TestTemplate
  public void testDisabledByDefault() throws NoSuchTableException {
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 2);

    String query = joinOnIdQuery();
    assertQueryContainsRuntimeFilters(query, 0);
    assertEquals(
        "Should have expected rows",
        sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
        sql(query));
  }

  @TestTemplate
  public void testUnpartitionedTablePrunesFilesByBounds() throws NoSuchTableException {
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 2);

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 1);

          // only the file holding id 1 may be read
          deleteNotMatchingFiles(Expressions.equal("id", 1), 3);

          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testLargeInList() throws NoSuchTableException {
    // 8 files with ids [1, 250], [251, 500], ...; the dim keys 1..300 are more than the 200 IN
    // literals InclusiveMetricsEvaluator can prune with
    createFactTableWithDisjointIdFiles(8, 250);
    createLongDim(1, 301);

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 1);

          deleteNotMatchingFiles(
              Expressions.and(
                  Expressions.greaterThanOrEqual("id", 1), Expressions.lessThanOrEqual("id", 300)),
              6);

          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id BETWEEN 1 AND 300 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testLargeInListWithGapsPrunesMiddleFiles() throws NoSuchTableException {
    // 8 files with ids [1, 250], ..., [1751, 2000]; 300 dim keys in [1, 150] and [1851, 2000].
    // A [min, max] range would keep all 8 files; checking each file's bounds against the sorted
    // keys keeps only the first and the last
    createFactTableWithDisjointIdFiles(8, 250);
    sql("CREATE TABLE dim (id BIGINT, date DATE) USING parquet");
    spark
        .range(1, 151)
        .union(spark.range(1851, 2001))
        .withColumn("date", expr("DATE '1970-01-02'"))
        .select("id", "date")
        .coalesce(1)
        .write()
        .mode("append")
        .insertInto("dim");

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 1);

          deleteNotMatchingFiles(
              Expressions.or(
                  Expressions.lessThanOrEqual("id", 150), Expressions.greaterThan("id", 1850)),
              6);

          assertEquals(
              "Should have expected rows",
              sql(
                  "SELECT * FROM %s WHERE id <= 150 OR id BETWEEN 1851 AND 2000 ORDER BY id",
                  tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testExchangeReuseWithRuntimeFilters() throws NoSuchTableException {
    // the same filtered fact scan appears twice; runtime filters pushed into the scan must not
    // stop the second copy from reusing the first one's exchanges (cf. SPARK-45866)
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 50);
    String query = selfJoinQuery();

    List<Object[]> expected = Lists.newArrayList();
    int[] offCounts = new int[2];
    withSQLConf(
        ImmutableMap.of("spark.sql.adaptive.enabled", "true"),
        () -> {
          expected.addAll(sql(query));
          String plan = executedPlan(query);
          offCounts[0] = StringUtils.countMatches(plan, "ReusedExchange");
          offCounts[1] = StringUtils.countMatches(plan, "BatchScan " + tableName);
        });

    withSQLConf(
        ImmutableMap.of(
            "spark.sql.adaptive.enabled",
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "0"),
        () -> {
          String explain = spark.sql("EXPLAIN " + query).collectAsList().get(0).getString(0);
          assertThat(explain).contains("dynamicpruningexpression(");
          assertEquals("Should have expected rows", expected, sql(query));

          String plan = executedPlan(query);
          assertThat(StringUtils.countMatches(plan, "ReusedExchange"))
              .as("Reused exchanges with runtime filters:%n%s", plan)
              .isGreaterThanOrEqualTo(Math.max(1, offCounts[0]));
          assertThat(StringUtils.countMatches(plan, "BatchScan " + tableName))
              .as("Fact table scans with runtime filters:%n%s", plan)
              .isEqualTo(offCounts[1])
              .isEqualTo(1);
        });
  }

  @TestTemplate
  public void testSelfJoinWithoutAqe() throws NoSuchTableException {
    // Known limitation without AQE: Spark also derives a runtime filter on pmod(id, 7) from the
    // other copy of the subquery. Iceberg ignores filters on expressions, but the extra filter
    // makes the two copies differ, so their shuffles are not reused. Results must stay correct.
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 50);
    String query = selfJoinQuery();

    List<Object[]> expected = Lists.newArrayList();
    withSQLConf(
        ImmutableMap.of("spark.sql.adaptive.enabled", "false"), () -> expected.addAll(sql(query)));

    withSQLConf(
        ImmutableMap.of(
            "spark.sql.adaptive.enabled",
            "false",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "0"),
        () -> assertEquals("Should have expected rows", expected, sql(query)));
  }

  private String selfJoinQuery() {
    return String.format(
        "WITH x AS ("
            + "  SELECT pmod(f.id, 7) AS k, count(*) AS c FROM %s f JOIN dim d "
            + "  ON f.id = d.id AND d.date = DATE '1970-01-02' GROUP BY pmod(f.id, 7)) "
            + "SELECT a.k, a.c, b.c FROM x a JOIN x b ON a.k = b.k ORDER BY a.k",
        tableName);
  }

  @TestTemplate
  public void testStringKey() throws NoSuchTableException {
    sql("CREATE TABLE %s (id BIGINT, key STRING) USING iceberg", tableName);
    configurePlanningMode(planningMode);

    Dataset<Row> df =
        spark
            .range(0, 400)
            .withColumn("key", expr("CONCAT('k', LPAD(CAST(id AS STRING), 4, '0'))"))
            .select("id", "key");
    writeDisjointFiles(df, "key", 4);

    sql("CREATE TABLE dim (key STRING, flag INT) USING parquet");
    spark
        .sql("SELECT 'k0007' AS key, 1 AS flag UNION ALL SELECT 'zzz' AS key, 0 AS flag")
        .coalesce(1)
        .write()
        .mode("append")
        .insertInto("dim");

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query =
              String.format(
                  "SELECT f.* FROM %s f JOIN dim d ON f.key = d.key AND d.flag = 1 ORDER BY id",
                  tableName);
          assertQueryContainsRuntimeFilters(query, 1);

          deleteNotMatchingFiles(Expressions.equal("key", "k0007"), 3);

          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE key = 'k0007' ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testColumnWithoutBoundsIsNotOffered() throws NoSuchTableException {
    createFactTableWithDisjointIdFiles(4, 100);
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('write.metadata.metrics.column.id' 'counts')",
        tableName);
    createLongDim(1, 2);

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 0);
          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testFilesWrittenWithoutBoundsAreNotPruned() throws NoSuchTableException {
    // files are written without bounds for id, then the metrics mode is changed: the metrics
    // config keeps bounds for id, but the files have none, so the column is not offered and all
    // files are read
    sql("CREATE TABLE %s (id BIGINT, data STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('write.metadata.metrics.column.id' 'none')", tableName);
    configurePlanningMode(planningMode);
    writeDisjointFiles(
        spark.range(1, 401).withColumn("data", expr("CAST(id AS STRING)")).select("id", "data"),
        "id",
        4);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('write.metadata.metrics.column.id' 'full')", tableName);

    Table table = validationCatalog.loadTable(tableIdent);
    for (DataFile file : table.currentSnapshot().addedDataFiles(table.io())) {
      assertThat(file.lowerBounds()).doesNotContainKey(table.schema().findField("id").fieldId());
    }

    createLongDim(1, 2);

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 0);
          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testSmallScanIsNotOffered() throws NoSuchTableException {
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 2);
    String query = joinOnIdQuery();

    // the default minimum scan size (1 GiB) is far above this table
    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED, "true"),
        () -> assertQueryContainsRuntimeFilters(query, 0));

    Table table = validationCatalog.loadTable(tableIdent);
    long tableBytes = 0;
    for (DataFile file : table.currentSnapshot().addedDataFiles(table.io())) {
      tableBytes += file.fileSizeInBytes();
    }

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            String.valueOf(tableBytes + 1)),
        () -> assertQueryContainsRuntimeFilters(query, 0));

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            String.valueOf(tableBytes)),
        () -> assertQueryContainsRuntimeFilters(query, 1));
  }

  @TestTemplate
  public void testUnclusteredColumnIsNotOffered() throws NoSuchTableException {
    // every file holds ids from the whole range, so bounds cannot prune any file
    sql("CREATE TABLE %s (id BIGINT, data STRING) USING iceberg", tableName);
    configurePlanningMode(planningMode);
    spark
        .range(1, 401)
        .withColumn("data", expr("CAST(id AS STRING)"))
        .select("id", "data")
        .repartition(4, expr("pmod(id, 4)"))
        .writeTo(tableName)
        .option(SparkWriteOptions.DISTRIBUTION_MODE, "none")
        .append();
    createLongDim(1, 2);
    String query = joinOnIdQuery();

    withSQLConf(FILE_METRICS_ON, () -> assertQueryContainsRuntimeFilters(query, 0));

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "0",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MAX_OVERLAP_PERCENT,
            "100"),
        () -> {
          assertQueryContainsRuntimeFilters(query, 1);
          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testInvalidGateSettingsAreRejected() throws NoSuchTableException {
    createFactTableWithDisjointIdFiles(4, 100);
    createLongDim(1, 2);
    String query = joinOnIdQuery();

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MAX_OVERLAP_PERCENT,
            "101"),
        () ->
            assertThatThrownBy(() -> sql(query))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be between 0 and 100"));

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "-1"),
        () ->
            assertThatThrownBy(() -> sql(query))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be >= 0"));
  }

  @TestTemplate
  public void testRowGroupsArePrunedInReadFiles() throws NoSuchTableException {
    // 4 files with ids [1, 400], ..., [1201, 1600], each with 4 row groups of 100 rows
    createFactTableWithSmallRowGroups(4, 400);
    createLongDim(1, 2);
    String query = joinOnIdQuery();
    String expected = String.format("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName);

    for (String vectorized : new String[] {"true", "false"}) {
      sql(
          "ALTER TABLE %s SET TBLPROPERTIES ('%s' = '%s')",
          tableName, TableProperties.PARQUET_VECTORIZATION_ENABLED, vectorized);

      withSQLConf(
          FILE_METRICS_ON,
          () -> {
            // the first file is kept, and only its first row group is read
            assertThat(scanOutputRows(query))
                .as("Rows read, vectorized=" + vectorized)
                .isEqualTo(100);
            assertEquals("Should have expected rows", sql(expected), sql(query));
          });

      withSQLConf(
          ImmutableMap.of(
              SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
              "true",
              SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
              "0",
              SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ROW_GROUP_FILTERING_ENABLED,
              "false"),
          () -> {
            // without row-group filtering, the whole first file is read
            assertThat(scanOutputRows(query))
                .as("Rows read, vectorized=" + vectorized)
                .isEqualTo(400);
            assertEquals("Should have expected rows", sql(expected), sql(query));
          });
    }
  }

  @TestTemplate
  public void testRowGroupsArePrunedWithLargeInList() throws NoSuchTableException {
    // 4 files with ids [1, 400], ..., [1201, 1600], each with 4 row groups of 100 rows;
    // 300 dim keys in [1, 150] and [1201, 1350] hit 2 row groups in each of the first and last file
    createFactTableWithSmallRowGroups(4, 400);
    createLongDim(spark.range(1, 151).union(spark.range(1201, 1351)));
    String query = joinOnIdQuery();

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          assertThat(scanOutputRows(query)).as("Rows read").isEqualTo(400);
          assertEquals(
              "Should have expected rows",
              sql(
                  "SELECT * FROM %s WHERE id <= 150 OR id BETWEEN 1201 AND 1350 ORDER BY id",
                  tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testNonSelectiveRuntimeFilterIsNotApplied() throws NoSuchTableException {
    // 4 files with ids [1, 400], ..., [1201, 1600]; the dim keys hit every file
    createFactTableWithSmallRowGroups(4, 400);
    createLongDim(spark.range(1, 1601, 400));
    String query = joinOnIdQuery();
    String expected =
        String.format("SELECT * FROM %s WHERE id IN (1, 401, 801, 1201) ORDER BY id", tableName);

    // the filter keeps all files, above the default maximum selectivity (90%): nothing is pruned
    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          assertQueryContainsRuntimeFilters(query, 1);
          assertThat(scanOutputRows(query)).as("Rows read").isEqualTo(1600);
          assertEquals("Should have expected rows", sql(expected), sql(query));
        });

    // when allowed, it is applied and skips all but the first row group of each file
    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "0",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MAX_SELECTIVITY_PERCENT,
            "100"),
        () -> {
          assertThat(scanOutputRows(query)).as("Rows read").isEqualTo(400);
          assertEquals("Should have expected rows", sql(expected), sql(query));
        });
  }

  @TestTemplate
  public void testSelectivityCheckIsPerConjunct() throws NoSuchTableException {
    // 4 files with ids [1, 400], ...; part = pmod(id, 2) spans [0, 1] in every file. A selective
    // filter on id is applied while a non-selective one on part, offered as well, is dropped
    createFactTableWithSmallRowGroups(4, 400);
    createLongDim(1, 2);
    String query =
        String.format(
            "SELECT f.* FROM %s f JOIN dim d ON f.id = d.id AND f.part = pmod(d.id, 2) "
                + "AND d.date = DATE '1970-01-02' ORDER BY id",
            tableName);

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE,
            "0",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_MAX_OVERLAP_PERCENT,
            "100"),
        () -> {
          assertThat(scanOutputRows(query)).as("Rows read").isEqualTo(100);
          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 1 ORDER BY id", tableName),
              sql(query));
        });
  }

  @TestTemplate
  public void testNullKeys() throws NoSuchTableException {
    sql("CREATE TABLE %s (id BIGINT, data STRING) USING iceberg", tableName);
    configurePlanningMode(planningMode);
    Dataset<Row> df =
        spark
            .range(1, 401)
            .withColumn("id", expr("IF(id % 10 = 0, NULL, id)"))
            .withColumn("data", expr("CAST(id AS STRING)"))
            .select("id", "data");
    writeDisjointFiles(df, "id", 4);

    sql("CREATE TABLE dim (id BIGINT, date DATE) USING parquet");
    spark
        .sql(
            "SELECT CAST(NULL AS BIGINT) AS id, DATE '1970-01-02' AS date "
                + "UNION ALL SELECT 5L AS id, DATE '1970-01-02' AS date "
                + "UNION ALL SELECT 9L AS id, DATE '1970-01-03' AS date")
        .coalesce(1)
        .write()
        .mode("append")
        .insertInto("dim");

    withSQLConf(
        FILE_METRICS_ON,
        () -> {
          String query = joinOnIdQuery();
          assertQueryContainsRuntimeFilters(query, 1);
          assertEquals(
              "Should have expected rows",
              sql("SELECT * FROM %s WHERE id = 5 ORDER BY id", tableName),
              sql(query));
        });
  }

  private void createFactTableWithDisjointIdFiles(int numFiles, int rowsPerFile)
      throws NoSuchTableException {
    sql("CREATE TABLE %s (id BIGINT, data STRING) USING iceberg", tableName);
    configurePlanningMode(planningMode);

    Dataset<Row> df =
        spark
            .range(1, (long) numFiles * rowsPerFile + 1)
            .withColumn("data", expr("CAST(id AS STRING)"))
            .select("id", "data");
    writeDisjointFiles(df, "id", numFiles);

    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.currentSnapshot().addedDataFiles(table.io())).hasSize(numFiles);
  }

  private void writeDisjointFiles(Dataset<Row> df, String column, int numFiles)
      throws NoSuchTableException {
    df.repartitionByRange(numFiles, col(column))
        .sortWithinPartitions(column)
        .writeTo(tableName)
        .option(SparkWriteOptions.DISTRIBUTION_MODE, "none")
        .append();
  }

  /** Creates dim(id, date) with ids [from, to) on 1970-01-02 plus one non-matching row. */
  private void createLongDim(long from, long to) {
    sql("CREATE TABLE dim (id BIGINT, date DATE) USING parquet");
    spark
        .range(from, to)
        .withColumn("date", expr("DATE '1970-01-02'"))
        .union(spark.range(100000, 100001).withColumn("date", expr("DATE '1970-01-03'")))
        .select("id", "date")
        .coalesce(1)
        .write()
        .mode("append")
        .insertInto("dim");
  }

  // files with ids [1, rowsPerFile], [rowsPerFile + 1, 2 * rowsPerFile], ..., written one at a
  // time so that the ranges are exact, with a row group every 100 rows
  private void createFactTableWithSmallRowGroups(int numFiles, int rowsPerFile)
      throws NoSuchTableException {
    sql(
        "CREATE TABLE %s (id BIGINT, part BIGINT, data STRING) USING iceberg "
            + "TBLPROPERTIES ('%s' = '1', '%s' = '100', '%s' = '100')",
        tableName,
        TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
        TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT,
        TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT);
    configurePlanningMode(planningMode);

    for (int file = 0; file < numFiles; file += 1) {
      spark
          .range((long) file * rowsPerFile + 1, (long) (file + 1) * rowsPerFile + 1, 1, 1)
          .withColumn("part", expr("pmod(id, 2)"))
          .withColumn("data", expr("CAST(id AS STRING)"))
          .select("id", "part", "data")
          .writeTo(tableName)
          .option(SparkWriteOptions.DISTRIBUTION_MODE, "none")
          .append();
    }

    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.currentSnapshot().addedDataFiles(table.io())).hasSize(1);
    assertThat(table.snapshots()).hasSize(numFiles);
  }

  // a dim whose keys for date 1970-01-02 are the given ids
  private void createLongDim(Dataset<Long> ids) {
    sql("CREATE TABLE dim (id BIGINT, date DATE) USING parquet");
    ids.withColumn("date", expr("DATE '1970-01-02'"))
        .select("id", "date")
        .coalesce(1)
        .write()
        .mode("append")
        .insertInto("dim");
  }

  /**
   * Runs the query without its ORDER BY and returns the number of records its tasks read from the
   * Iceberg table: all records read minus those read from the dim, which is read once for the
   * broadcast that the runtime filter reuses. ORDER BY is removed because its range partitioning
   * runs an extra sampling job over the scan.
   */
  private long scanOutputRows(String query) {
    int orderBy = query.lastIndexOf(" ORDER BY ");
    String unordered = orderBy >= 0 ? query.substring(0, orderBy) : query;
    return recordsRead(unordered) - recordsRead("SELECT * FROM dim");
  }

  private long recordsRead(String query) {
    AtomicLong recordsRead = new AtomicLong();
    SparkListener listener =
        new SparkListener() {
          @Override
          public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
            if (taskEnd.taskMetrics() != null) {
              recordsRead.addAndGet(taskEnd.taskMetrics().inputMetrics().recordsRead());
            }
          }
        };

    drainListenerBus();
    spark.sparkContext().addSparkListener(listener);
    try {
      spark.sql(query).collectAsList();
      drainListenerBus();
      return recordsRead.get();
    } finally {
      spark.sparkContext().removeSparkListener(listener);
    }
  }

  private void drainListenerBus() {
    try {
      spark.sparkContext().listenerBus().waitUntilEmpty();
    } catch (TimeoutException e) {
      throw new RuntimeException(e);
    }
  }

  private String joinOnIdQuery() {
    return String.format(
        "SELECT f.* FROM %s f JOIN dim d ON f.id = d.id AND d.date = DATE '1970-01-02' ORDER BY id",
        tableName);
  }

  /** Runs the query and returns the executed plan (only the final plan under AQE). */
  private String executedPlan(String query) {
    Dataset<Row> df = spark.sql(query);
    df.collectAsList();
    String plan = df.queryExecution().executedPlan().toString();
    // under AQE, drop the top-level initial plan that is printed after the final plan
    int initialPlan = plan.indexOf("\n+- == Initial Plan ==");
    return initialPlan >= 0 ? plan.substring(0, initialPlan) : plan;
  }

  private void assertQueryContainsRuntimeFilters(String query, int expectedFilterCount) {
    List<Row> output = spark.sql("EXPLAIN EXTENDED " + query).collectAsList();
    String plan = output.get(0).getString(0);
    int actualFilterCount = StringUtils.countMatches(plan, "dynamicpruningexpression");
    assertThat(actualFilterCount)
        .as("Query should have %d runtime filter(s)", expectedFilterCount)
        .isEqualTo(expectedFilterCount);
  }

  // delete files that don't match the filter to ensure only required files are read
  private void deleteNotMatchingFiles(Expression filter, int expectedDeletedFileCount) {
    Table table = validationCatalog.loadTable(tableIdent);
    FileIO io = table.io();

    Set<String> matchingFileLocations = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> files = table.newScan().filter(filter).planFiles()) {
      for (FileScanTask file : files) {
        matchingFileLocations.add(file.file().location());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    Set<String> deletedFileLocations = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> files = table.newScan().planFiles()) {
      for (FileScanTask file : files) {
        String path = file.file().location();
        if (!matchingFileLocations.contains(path)) {
          io.deleteFile(path);
          deletedFileLocations.add(path);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    assertThat(deletedFileLocations)
        .as("Deleted unexpected number of files")
        .hasSize(expectedDeletedFileCount);
  }
}
