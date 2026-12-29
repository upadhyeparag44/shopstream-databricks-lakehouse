
import dlt 

@dlt.table(name = "pipe_events_bronze", comment = "Raw order events from the live feed")
def pipe_events_bronze():
    return (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .load("/Volumes/shopstream/core/events/orders_stream"))


#Declare a materialized view on top
# Second transformation file, second declaration. A daily revenue summary computed from the streaming table:

import dlt
from pyspark.sql.functions import to_date, expr

@dlt.table(name = "pipe_daily_revenue", comment = "Daily revenue from the live event stream")
def pipe_daily_revenue():
    return (dlt.read("pipe_events_bronze")
    .where("status = 'completed'")
    .groupBy(to_date("event_ts").alias("event_date"))
    .agg(expr("count(*) as events"), expr("round(sum(quantity * unit_price),2)as revenue")))

