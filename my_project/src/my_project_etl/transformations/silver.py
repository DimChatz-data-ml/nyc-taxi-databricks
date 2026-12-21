from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name='silver_yellow_trips', 
                      comment='silver yellow trips, data been transformed from the bronze layer',
                      table_properties={"delta.feature.timestampNtz": "supported"},
                      schema="""
    vendor_id INT,
    pickup_datetime TIMESTAMP_NTZ,
    dropoff_datetime TIMESTAMP_NTZ,
    passenger_count INT,
    trip_distance DOUBLE,
    ratecode_id INT,
    store_and_fwd_flag STRING,
    pickup_location_id INT,
    dropoff_location_id INT,
    payment_type INT,
    fare_amount DECIMAL(10,2),
    extra DECIMAL(10,2),
    mta_tax DECIMAL(10,2),
    tip_amount DECIMAL(10,2),
    tolls_amount DECIMAL(10,2),
    improvement_surcharge DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    congestion_surcharge DECIMAL(10,2),
    airport_fee DECIMAL(10,2),
    _source_file STRING
"""
                      )
@dp.expect_or_drop('valid_fare_amount', 'fare_amount > 0')
@dp.expect_or_drop('valid_pickup_before_dropoff', 'pickup_datetime <  dropoff_datetime')
@dp.expect('vendor_id_not_null','vendor_id is not null')
@dp.expect('trip_distance_not_negative' ,'trip_distance >= 0')
@dp.expect_or_drop('trip_distance_normal','trip_distance <= 100')
@dp.expect_or_drop('pickup_dropoff_difference','unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime) < 10800')
@dp.expect_or_drop('pickup_in_file_month',
    r"date_format(pickup_datetime, 'yyyy-MM') = regexp_extract(_source_file, '(\\d{4}-\\d{2})\\.parquet$', 1)")
def silver_yellow_trips():
    df=spark.read.table('bronze_yellow_trips')
    amounts_cols=['fare_amount','extra','mta_tax','tip_amount','tolls_amount','improvement_surcharge','total_amount','congestion_surcharge',]
    return df.select((F.col("VendorID").cast('int')).alias('vendor_id'),
           F.col("tpep_pickup_datetime").alias('pickup_datetime'),
           F.col("tpep_dropoff_datetime").alias('dropoff_datetime'),
           F.col('passenger_count').cast('int'),
           F.col('trip_distance'),
           F.col('RatecodeID').cast('int').alias('ratecode_id'),
           F.col('store_and_fwd_flag'),
           F.col('PULocationID').alias('pickup_location_id'),
           F.col('DOLocationID').alias('dropoff_location_id'),
           F.col('payment_type').cast('int'),
           *[F.col(col).cast('decimal(10,2)').alias(col) for col in amounts_cols],
           F.col('Airport_fee').cast('decimal(10,2)').alias('airport_fee'),
           F.col('_source_file')

    )



@dp.materialized_view(name='silver_green_trips', 
                      comment='silver green trips, data been transformed from the bronze layer',
                      table_properties={"delta.feature.timestampNtz": "supported"},
                      schema="""
    vendor_id INT,
    pickup_datetime TIMESTAMP_NTZ,
    dropoff_datetime TIMESTAMP_NTZ,
    passenger_count INT,
    trip_distance DOUBLE,
    ratecode_id INT,
    store_and_fwd_flag STRING,
    pickup_location_id INT,
    dropoff_location_id INT,
    payment_type INT,
    fare_amount DECIMAL(10,2),
    extra DECIMAL(10,2),
    mta_tax DECIMAL(10,2),
    tip_amount DECIMAL(10,2),
    tolls_amount DECIMAL(10,2),
    improvement_surcharge DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    congestion_surcharge DECIMAL(10,2),
    ehail_fee DECIMAL(10,2),
    trip_type INT,
    _source_file STRING
"""
                      )
@dp.expect_or_drop('valid_fare_amount', 'fare_amount > 0')
@dp.expect_or_drop('valid_pickup_before_dropoff', 'pickup_datetime <  dropoff_datetime')
@dp.expect('vendor_id_not_null','vendor_id is not null')
@dp.expect('trip_distance_not_negative' ,'trip_distance >= 0')
@dp.expect_or_drop('trip_distance_normal','trip_distance <= 100')
@dp.expect_or_drop('pickup_dropoff_difference','unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime) < 10800')
@dp.expect_or_drop('pickup_in_file_month',
    r"date_format(pickup_datetime, 'yyyy-MM') = regexp_extract(_source_file, '(\\d{4}-\\d{2})\\.parquet$', 1)")
def silver_green_trips():
    df=spark.read.table('bronze_green_trips')
    amounts_cols=['fare_amount','extra','mta_tax','tip_amount','tolls_amount','improvement_surcharge','total_amount','congestion_surcharge',]
    return df.select((F.col("VendorID").cast('int')).alias('vendor_id'),
           F.col("lpep_pickup_datetime").alias('pickup_datetime'),
           F.col("lpep_dropoff_datetime").alias('dropoff_datetime'),
           F.col('passenger_count').cast('int'),
           F.col('trip_distance'),
           F.col('RatecodeID').cast('int').alias('ratecode_id'),
           F.col('store_and_fwd_flag'),
           F.col('PULocationID').alias('pickup_location_id'),
           F.col('DOLocationID').alias('dropoff_location_id'),
           F.col('payment_type').cast('int'),
           *[F.col(col).cast('decimal(10,2)').alias(col) for col in amounts_cols],
           F.col('ehail_fee').cast('decimal(10,2)'),
           F.col('trip_type').cast('int'),
           F.col('_source_file')

    )