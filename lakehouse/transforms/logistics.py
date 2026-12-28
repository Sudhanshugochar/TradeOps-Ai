"""Transforms for the (synthetic) ports, suppliers, shipments and shipment events."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PORT_COLUMNS = ["port_id", "port_name", "country", "latitude", "longitude", "batch_id", "ingested_at"]
SUPPLIER_COLUMNS = ["supplier_id", "supplier_name", "country", "commodity_category", "total_orders",
                    "completed_orders", "delayed_orders", "on_time_delivery_rate", "avg_delivery_days",
                    "contract_value", "supplier_performance_score", "is_synthetic", "batch_id", "ingested_at"]
SHIPMENT_COLUMNS = ["shipment_id", "vessel_id", "commodity_id", "supplier_id", "origin_port_id",
                    "destination_port_id", "quantity", "quantity_unit", "cargo_value", "currency",
                    "departure_date", "expected_arrival_date", "actual_arrival_date", "status",
                    "distance_km", "vessel_speed_knots", "transportation_cost", "delay_hours",
                    "is_synthetic", "batch_id", "ingested_at"]
EVENT_COLUMNS = ["shipment_id", "event_type", "event_timestamp", "latitude", "longitude",
                 "description", "is_simulated", "batch_id", "ingested_at"]

SHIPMENT_STATUSES = ["Scheduled", "Loading", "Departed", "In Transit", "At Port", "Delayed",
                     "Delivered", "Cancelled"]
EVENT_TYPES = ["Loading", "Departed", "Position Update", "Delay Flagged", "At Port",
               "Arrived", "Delivered", "Cancelled"]


def transform_ports(raw: DataFrame) -> DataFrame:
    return raw.select(
        "batch_id", "ingested_at", "port_id", "port_name", "country",
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"))


def validate_ports(df: DataFrame) -> DataFrame:
    reason = (F.when(F.col("port_id").isNull(), "missing_port_id")
               .when(F.col("latitude").isNull() | F.col("longitude").isNull(), "missing_coordinates")
               .when(~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180),
                     "coordinates_out_of_range"))
    return df.withColumn("reject_reason", reason)


def transform_suppliers(raw: DataFrame) -> DataFrame:
    total = F.col("total_orders").cast("long")
    delayed = F.col("delayed_orders").cast("long")
    return raw.select(
        "batch_id", "ingested_at", "supplier_id", "supplier_name", "country", "commodity_category",
        total.alias("total_orders"),
        F.col("completed_orders").cast("long").alias("completed_orders"),
        delayed.alias("delayed_orders"),
        F.round(1 - delayed / total, 4).alias("on_time_delivery_rate"),
        F.col("avg_delivery_days").cast("double").alias("avg_delivery_days"),
        F.col("contract_value").cast("double").alias("contract_value"),
        F.col("supplier_performance_score").cast("double").alias("supplier_performance_score"),
        F.col("is_synthetic").cast("boolean").alias("is_synthetic"))


def validate_suppliers(df: DataFrame) -> DataFrame:
    reason = (F.when(F.col("supplier_id").isNull(), "missing_supplier_id")
               .when(F.col("total_orders").isNull() | (F.col("total_orders") <= 0), "invalid_total_orders")
               .when(F.col("delayed_orders") > F.col("total_orders"), "delayed_exceeds_total")
               .when(~F.col("supplier_performance_score").between(0, 100), "score_out_of_range"))
    return df.withColumn("reject_reason", reason)


def transform_shipments(raw: DataFrame) -> DataFrame:
    ts = lambda c: F.to_timestamp(F.col(c))  # noqa: E731  (ISO-8601 strings with offset)
    return raw.select(
        "batch_id", "ingested_at", "shipment_id", "vessel_id", "commodity_id", "supplier_id",
        "origin_port_id", "destination_port_id",
        F.col("quantity").cast("double").alias("quantity"), "quantity_unit",
        F.col("cargo_value").cast("double").alias("cargo_value"), "currency",
        ts("departure_date").alias("departure_date"),
        ts("expected_arrival_date").alias("expected_arrival_date"),
        ts("actual_arrival_date").alias("actual_arrival_date"),
        "status",
        F.col("distance_km").cast("double").alias("distance_km"),
        F.col("vessel_speed_knots").cast("double").alias("vessel_speed_knots"),
        F.col("transportation_cost").cast("double").alias("transportation_cost"),
        F.col("delay_hours").cast("double").alias("delay_hours"),
        F.col("is_synthetic").cast("boolean").alias("is_synthetic"))


def validate_shipments(df: DataFrame, suppliers: DataFrame, ports: DataFrame) -> DataFrame:
    """Business rules + referential integrity against the Silver suppliers and ports tables."""
    s = suppliers.select(F.col("supplier_id").alias("_s")).distinct()
    o = ports.select(F.col("port_id").alias("_o")).distinct()
    d = ports.select(F.col("port_id").alias("_d")).distinct()
    j = (df.join(s, F.col("supplier_id") == F.col("_s"), "left")
           .join(o, F.col("origin_port_id") == F.col("_o"), "left")
           .join(d, F.col("destination_port_id") == F.col("_d"), "left"))
    reason = (F.when(F.col("shipment_id").isNull(), "missing_shipment_id")
               .when(F.col("departure_date").isNull() | F.col("expected_arrival_date").isNull(),
                     "missing_dates")
               .when(F.col("expected_arrival_date") <= F.col("departure_date"), "arrival_before_departure")
               .when(F.col("actual_arrival_date") < F.col("departure_date"), "actual_before_departure")
               .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
               .when(F.col("cargo_value").isNull() | (F.col("cargo_value") <= 0), "invalid_cargo_value")
               .when(~F.col("status").isin(*SHIPMENT_STATUSES), "invalid_status")
               .when(F.col("_s").isNull(), "unknown_supplier")
               .when(F.col("_o").isNull(), "unknown_origin_port")
               .when(F.col("_d").isNull(), "unknown_destination_port")
               .when(F.col("origin_port_id") == F.col("destination_port_id"), "same_origin_destination"))
    return j.withColumn("reject_reason", reason).drop("_s", "_o", "_d")


def transform_events(raw: DataFrame) -> DataFrame:
    return raw.select(
        "batch_id", "ingested_at", "shipment_id", "event_type",
        F.to_timestamp(F.col("event_timestamp")).alias("event_timestamp"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        "description", F.col("is_simulated").cast("boolean").alias("is_simulated"))


def validate_events(df: DataFrame, shipments: DataFrame) -> DataFrame:
    sh = shipments.select(F.col("shipment_id").alias("_sh")).distinct()
    j = df.join(sh, F.col("shipment_id") == F.col("_sh"), "left")
    reason = (F.when(F.col("shipment_id").isNull(), "missing_shipment_id")
               .when(F.col("event_timestamp").isNull(), "invalid_timestamp")
               .when(~F.col("event_type").isin(*EVENT_TYPES), "invalid_event_type")
               .when(~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180),
                     "coordinates_out_of_range")
               .when(F.col("_sh").isNull(), "unknown_shipment"))
    return j.withColumn("reject_reason", reason).drop("_sh")
