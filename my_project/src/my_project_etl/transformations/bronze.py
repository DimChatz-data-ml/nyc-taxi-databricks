from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="bronze_yellow_trips",
    comment="Raw yellow taxi trips, loaded as-is from the raw volume",
    table_properties={"delta.feature.timestampNtz": "supported"}
    )
def bronze_yellow():
    df = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format",'parquet')
        .load("/Volumes/workspace/ny_taxi/raw/yellow")
        .withColumn('_source_file',F.col('_metadata.file_path'))
    )
    return df




@dp.table(name="bronze_green_trips",
    comment="Raw green taxi trips, loaded as-is from the raw volume",
    table_properties={"delta.feature.timestampNtz": "supported"})
def bronze_green():
    df = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format",'parquet')
        .load("/Volumes/workspace/ny_taxi/raw/green")
        .withColumn('_source_file',F.col('_metadata.file_path'))
    )
    return df
