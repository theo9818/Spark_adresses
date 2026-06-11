#!/bin/bash
. ./setup.sh

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 <parquet_path>"
    exit 1
fi

ARCHIVE_PATH=$1

spark_run viewPath "$ARCHIVE_PATH"