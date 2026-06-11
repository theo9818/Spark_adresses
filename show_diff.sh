#!/bin/bash
. ./setup.sh # Source la configuration Spark pour utiliser spark_run

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 <date_YYYY-MM-DD>"
    echo "Exemple: $0 2025-02-17"
    exit 1
fi

DATE_TO_SHOW=$1

# Lance SparkMain avec l'argument 'showDiffAtDate' et la date
spark_run showDiffAtDate "$DATE_TO_SHOW"