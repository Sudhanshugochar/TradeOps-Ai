"""Weather transforms: Open-Meteo raw responses -> observations and hourly forecasts."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

OBS_COLUMNS = ["port_id", "observation_timestamp", "temperature_c", "wind_speed_kmh",
               "precipitation_mm", "batch_id", "ingested_at"]
FC_COLUMNS = ["port_id", "forecast_issue_time", "forecast_valid_time", "temperature_c",
              "wind_speed_kmh", "precipitation_mm", "visibility_m", "wave_height_m",
              "batch_id", "ingested_at"]
TS_FORMAT = "yyyy-MM-dd'T'HH:mm"


def transform_observations(raw: DataFrame) -> DataFrame:
    return raw.select(
        "batch_id", "ingested_at", "port_id",
        F.to_timestamp(F.col("forecast.current.time"), TS_FORMAT).alias("observation_timestamp"),
        F.col("forecast.current.temperature_2m").cast("double").alias("temperature_c"),
        F.col("forecast.current.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
        F.col("forecast.current.precipitation").cast("double").alias("precipitation_mm"),
    )


def validate_observations(df: DataFrame) -> DataFrame:
    reason = (F.when(F.col("port_id").isNull(), "missing_port_id")
               .when(F.col("observation_timestamp").isNull(), "invalid_timestamp")
               .when(F.col("wind_speed_kmh").isNull() & F.col("temperature_c").isNull()
                     & F.col("precipitation_mm").isNull(), "missing_measurements")
               .when((F.col("wind_speed_kmh") < 0) | (F.col("precipitation_mm") < 0), "negative_value"))
    return df.withColumn("reject_reason", reason)


def transform_forecasts(raw: DataFrame) -> DataFrame:
    """One row per port per forecast hour. forecast_issue_time = when we fetched it."""
    h = "forecast.hourly"
    zipped = raw.select(
        "batch_id", "ingested_at", "port_id",
        F.arrays_zip(
            F.col(f"{h}.time").alias("t"),
            F.col(f"{h}.temperature_2m").alias("temperature_c"),
            F.col(f"{h}.wind_speed_10m").alias("wind_speed_kmh"),
            F.col(f"{h}.precipitation").alias("precipitation_mm"),
            F.col(f"{h}.visibility").alias("visibility_m"),
        ).alias("z"))
    rows = zipped.select("batch_id", "ingested_at", "port_id", F.explode_outer("z").alias("r"))
    fc = rows.select(
        "batch_id", "port_id",
        F.col("ingested_at").alias("forecast_issue_time"),
        "ingested_at",
        F.to_timestamp(F.col("r.t"), TS_FORMAT).alias("forecast_valid_time"),
        F.col("r.temperature_c").cast("double").alias("temperature_c"),
        F.col("r.wind_speed_kmh").cast("double").alias("wind_speed_kmh"),
        F.col("r.precipitation_mm").cast("double").alias("precipitation_mm"),
        F.col("r.visibility_m").cast("double").alias("visibility_m"),
    )

    marine_fields = raw.schema["marine"].dataType.fieldNames() if "marine" in raw.columns else []
    if "hourly" not in marine_fields:  # every marine call failed: no wave data at all
        return fc.withColumn("wave_height_m", F.lit(None).cast("double"))

    mz = raw.select("batch_id", "port_id", F.arrays_zip(
        F.col("marine.hourly.time").alias("t"),
        F.col("marine.hourly.wave_height").alias("wave_height_m")).alias("z"))
    waves = (mz.select("batch_id", "port_id", F.explode_outer("z").alias("m"))
               .select(F.col("batch_id").alias("_b"), F.col("port_id").alias("_p"),
                       F.to_timestamp(F.col("m.t"), TS_FORMAT).alias("_t"),
                       F.col("m.wave_height_m").cast("double").alias("wave_height_m")))
    return (fc.join(waves, (fc.batch_id == waves._b) & (fc.port_id == waves._p)
                    & (fc.forecast_valid_time == waves._t), "left")
              .drop("_b", "_p", "_t"))


def validate_forecasts(df: DataFrame) -> DataFrame:
    reason = (F.when(F.col("port_id").isNull(), "missing_port_id")
               .when(F.col("forecast_valid_time").isNull(), "invalid_timestamp")
               .when((F.col("wind_speed_kmh") < 0) | (F.col("precipitation_mm") < 0)
                     | (F.col("wave_height_m") < 0), "negative_value"))
    return df.withColumn("reject_reason", reason)
