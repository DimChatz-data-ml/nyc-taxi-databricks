from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name='gold_trips_enriched',comment='we create the gold table,based on silver,with duration in seconds',
                      table_properties={"delta.feature.timestampNtz": "supported"},)
def gold_trips_enriched():
    df_yellow=spark.read.table('silver_yellow_trips')
    df_yellow=df_yellow.withColumn('taxi_type', F.lit('yellow'))

    df_green=spark.read.table('silver_green_trips')
    df_green=df_green.withColumn('taxi_type', F.lit('green'))

    df_union=df_yellow.unionByName(df_green,allowMissingColumns=True)

    df_gold=df_union.withColumn('trip_duration_seconds', F.unix_timestamp('dropoff_datetime')-F.unix_timestamp('pickup_datetime'))
    
    return df_gold





@dp.materialized_view(name='gold_daily_summary',comment='new table,some aggregations for each day')
def gold_daily_summary():
    df=spark.read.table('gold_trips_enriched')
    df=df.withColumn('pickup_date', F.to_date('pickup_datetime')) \
        .groupBy('pickup_date','taxi_type')\
        .agg(F.sum('trip_duration_seconds').alias('total_duration_seconds'),
            F.count('*').alias('total_trips'),
            F.sum('trip_distance').alias('total_distance'),
            F.sum('fare_amount').alias('total_fare')
        )
    
    return df


@dp.materialized_view(name='gold_kpi_summary',comment='new table,aggregations for taxi type and month')
def gold_kpi_summary():
    df=spark.read.table('gold_daily_summary')
    df=df.withColumn('month',F.trunc('pickup_date','month'))\
    .groupBy('taxi_type','month')\
        .agg(
            F.round(F.sum('total_duration_seconds')/60/F.sum("total_trips"),2).alias('avg_duration_minutes'),
            F.round(F.sum('total_distance')/F.sum('total_trips'),2).alias('avg_distance'),
            F.round(F.sum('total_fare')/F.sum('total_trips'),2).alias('avg_fare')
            )
    
    return df    










