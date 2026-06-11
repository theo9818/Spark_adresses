#!/bin/bash
export SPARK_JAR="./target/bal-data-processor-1.0-SNAPSHOT.jar"

function spark_run {
    local feature=$1
    shift
    
    # Si vous avez 16Go de RAM, mettez 10g ici. Sinon laissez 8g.
    local DRIVER_MEMORY="10g" 
    
    spark-submit \
        --class fr.esilv.bigdata.SparkMain \
        --master "local[*]" \
        --driver-memory "$DRIVER_MEMORY" \
        --conf "spark.sql.shuffle.partitions=400" \
        --conf "spark.network.timeout=300s" \
        --conf "spark.executor.heartbeatInterval=60s" \
        --conf "spark.memory.storageFraction=0.1" \
        --conf "spark.sql.parquet.compression.codec=snappy" \
        "$SPARK_JAR" \
        "$feature" "$@"
}