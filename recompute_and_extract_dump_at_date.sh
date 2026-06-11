#!/bin/bash
. ./setup.sh # Source le fichier de configuration

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <date_YYYY-MM-DD> <outputDir>"
    exit 1
fi

DATE=$1
OUTPUT_DIR=$2

spark_run recomputeDump "$DATE" "$OUTPUT_DIR"