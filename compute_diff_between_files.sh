#!/bin/bash
. ./setup.sh # Source le fichier de configuration

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <parquetDir1> <parquetDir2>"
    exit 1
fi

DIR1=$1
DIR2=$2

spark_run computeDiff "$DIR1" "$DIR2"