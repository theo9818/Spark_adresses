#!/bin/bash
. ./setup.sh # Source le fichier de configuration

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <date_YYYY-MM-DD> <csvFile_path>"
    exit 1
fi

DATE=$1
CSV_FILE=$2

spark_run integrateDaily "$DATE" "$CSV_FILE"