package fr.esilv.bigdata;

import org.apache.spark.sql.*;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class SparkMain {
    private static final String DATA_ROOT = "bal.db/";
    private static final String LATEST_PATH = DATA_ROOT + "bal_latest";
    private static final String DIFF_PATH = DATA_ROOT + "bal_diff";
    private static final String TEMP_SOURCE_PARTITIONED = "temp_source_partitioned";

    private static final StructType SOURCE_CSV_SCHEMA = DataTypes.createStructType(new org.apache.spark.sql.types.StructField[]{
        DataTypes.createStructField("uid_adresse", DataTypes.StringType, true),
        DataTypes.createStructField("cle_interop", DataTypes.StringType, true),
        DataTypes.createStructField("commune_insee", DataTypes.StringType, true),
        DataTypes.createStructField("commune_nom", DataTypes.StringType, true),
        DataTypes.createStructField("commune_deleguee_insee", DataTypes.StringType, true),
        DataTypes.createStructField("commune_deleguee_nom", DataTypes.StringType, true),
        DataTypes.createStructField("voie_nom", DataTypes.StringType, true),
        DataTypes.createStructField("lieudit_complement_nom", DataTypes.StringType, true),
        DataTypes.createStructField("numero", DataTypes.StringType, true),
        DataTypes.createStructField("suffixe", DataTypes.StringType, true),
        DataTypes.createStructField("position", DataTypes.StringType, true),
        DataTypes.createStructField("x", DataTypes.StringType, true),
        DataTypes.createStructField("y", DataTypes.StringType, true),
        DataTypes.createStructField("long", DataTypes.DoubleType, true),
        DataTypes.createStructField("lat", DataTypes.DoubleType, true),
        DataTypes.createStructField("cad_parcelles", DataTypes.StringType, true),
        DataTypes.createStructField("source", DataTypes.StringType, true),
        DataTypes.createStructField("date_der_maj", DataTypes.StringType, true),
        DataTypes.createStructField("certification_commune", DataTypes.IntegerType, true)
    });

    public static void main(String[] args) {
        if (args.length == 0) System.exit(1);
        String feature = args[0];
        SparkSession spark = SparkSession.builder()
                .appName("BALProcessor")
                .config("spark.driver.maxResultSize", "2g")
                .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                .getOrCreate();

        try {
            switch (feature) {
                case "integrateDaily": 
                    integrateDailyFile(spark, args[1], args[2]); 
                    break;
                case "report": 
                    runReport(spark); 
                    break;
                case "recomputeDump": 
                    recomputeDumpAtDate(spark, args[1], args[2]); 
                    break;
                case "computeDiff": 
                    computeDiffBetweenFiles(spark, args[1], args[2]); 
                    break;
                case "showLatest": 
                    spark.read().parquet(LATEST_PATH).show(10, false); 
                    break;
                case "viewPath": 
                    spark.read().parquet(args[1]).show(50, false); 
                    break;
                default: 
                    System.out.println("Unknown feature: " + feature);
            }
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        } finally {
            spark.stop();
        }
    }

    private static void integrateDailyFile(SparkSession spark, String date, String csvFile) throws IOException {
        FileSystem fs = FileSystem.get(spark.sparkContext().hadoopConfiguration());

        // PHASE 1: Pré-partitionnement de la source pour limiter l'usage RAM
        Dataset<Row> rawSource = spark.read()
            .option("header","true")
            .option("delimiter",";")
            .schema(SOURCE_CSV_SCHEMA)
            .csv(csvFile)
            .withColumn("id", functions.concat_ws("_", functions.col("cle_interop"), functions.col("numero"), functions.col("suffixe")))
            .withColumn("department_code", functions.substring(functions.col("commune_insee"), 0, 2))
            .withColumn("content_hash", functions.sha2(functions.concat_ws("|", functions.col("long"), functions.col("lat"), functions.col("numero"), functions.col("voie_nom")), 256))
            .select("id", "long", "lat", "numero", "voie_nom", "commune_insee", "department_code", "content_hash");

        fs.delete(new Path(TEMP_SOURCE_PARTITIONED), true);
        rawSource.write().partitionBy("department_code").parquet(TEMP_SOURCE_PARTITIONED);

        // PHASE 2: Calcul du DIFF par département
        List<String> departments = rawSource.select("department_code").distinct().as(Encoders.STRING()).collectAsList();
        Collections.sort(departments);

        for (String dept : departments) {
            Dataset<Row> todayDept = spark.read().parquet(TEMP_SOURCE_PARTITIONED + "/department_code=" + dept)
                                          .withColumn("department_code", functions.lit(dept));

            Dataset<Row> prevDept;
            Path p = new Path(LATEST_PATH + "/department_code=" + dept);
            if (fs.exists(p)) {
                prevDept = spark.read().parquet(p.toString());
            } else {
                prevDept = spark.createDataFrame(Collections.emptyList(), todayDept.schema());
            }

            Dataset<Row> diffDept = todayDept.alias("t").join(prevDept.alias("p"), functions.col("t.id").equalTo(functions.col("p.id")), "fullouter")
                .select(
                    functions.coalesce(functions.col("t.id"), functions.col("p.id")).as("id"),
                    functions.lit(date).as("day_partition"),
                    functions.when(functions.col("p.id").isNull(), "INSERT")
                             .when(functions.col("t.id").isNull(), "DELETE")
                             .when(functions.col("t.content_hash").notEqual(functions.col("p.content_hash")), "UPDATE")
                             .otherwise("NO_CHANGE").as("operation"),
                    functions.when(functions.col("t.id").isNotNull(), functions.struct(functions.col("t.*")))
                             .otherwise(functions.struct(functions.col("p.*"))).as("payload")
                ).filter("operation != 'NO_CHANGE'");

            if (!diffDept.isEmpty()) {
                diffDept.write().mode(SaveMode.Append).partitionBy("day_partition").parquet(DIFF_PATH);
            }
            
            todayDept.write().mode(SaveMode.Append).partitionBy("department_code").parquet(LATEST_PATH + "_new");
        }

        fs.delete(new Path(LATEST_PATH), true);
        fs.rename(new Path(LATEST_PATH + "_new"), new Path(LATEST_PATH));
        fs.delete(new Path(TEMP_SOURCE_PARTITIONED), true);
        System.out.println("Integration logic for " + date + " completed.");
    }

    private static void recomputeDumpAtDate(SparkSession spark, String targetDate, String outputDir) {
        // Reconstruction à partir des différences stockées (Time Travel)
        Dataset<Row> allDiffs = spark.read().parquet(DIFF_PATH)
                .filter(functions.col("day_partition").leq(targetDate));

        WindowSpec window = Window.partitionBy("id").orderBy(functions.col("day_partition").desc());

        Dataset<Row> latestState = allDiffs.withColumn("rank", functions.row_number().over(window))
                .filter("rank = 1")
                .filter("operation != 'DELETE'")
                .select("payload.*");

        latestState.write().mode(SaveMode.Overwrite).parquet(outputDir);
        System.out.println("Dump as-of " + targetDate + " extracted to " + outputDir);
    }

    private static void computeDiffBetweenFiles(SparkSession spark, String path1, String path2) {
        Dataset<Row> df1 = spark.read().parquet(path1);
        Dataset<Row> df2 = spark.read().parquet(path2);

        df1.alias("a").join(df2.alias("b"), functions.col("a.id").equalTo(functions.col("b.id")), "fullouter")
            .select(
                functions.coalesce(functions.col("a.id"), functions.col("b.id")).as("id"),
                functions.when(functions.col("a.id").isNull(), "NEW_IN_B")
                         .when(functions.col("b.id").isNull(), "DELETED_IN_B")
                         .when(functions.col("a.content_hash").notEqual(functions.col("b.content_hash")), "MODIFIED")
                         .otherwise("SAME").as("status")
            )
            .filter("status != 'SAME'")
            .show(100, false);
    }

    private static void runReport(SparkSession spark) {
        try {
            Dataset<Row> df = spark.read().parquet(LATEST_PATH);
            System.out.println("Total addresses: " + df.count());
            df.groupBy("department_code").count().orderBy(functions.col("count").desc()).show(20);
        } catch (Exception e) {
            System.out.println("No data available for report.");
        }
    }
}