#!/bin/bash
. ./setup.sh # Source la configuration Spark pour utiliser spark_run

# Lance SparkMain avec l'argument 'showLatest'
spark_run showLatest