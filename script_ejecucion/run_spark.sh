#!/bin/bash

# Variables de entorno (NO subir reales a GitHub)
export AWS_ACCESS_KEY_ID=TU_ACCESS_KEY
export AWS_SECRET_ACCESS_KEY=TU_SECRET_KEY

# Ejecutar Spark
./bin/spark-submit \
  --master spark://AAAAAAA.cloud:7077 \ 
  --packages org.apache.hadoop:hadoop-aws:3.3.2 \
  --conf spark.executorEnv.AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \
  --conf spark.executorEnv.AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY \
  --conf spark.driverEnv.AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \
  --conf spark.driverEnv.AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY \
  src/pipeline_s3_spark.py