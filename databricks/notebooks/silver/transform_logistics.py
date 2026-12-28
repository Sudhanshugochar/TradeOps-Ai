"""Silver job: ports, suppliers, shipments and shipment events (synthetic data) -> Delta tables.

Order matters: ports and suppliers first, because shipments are checked against them,
and events are checked against the shipments table.

Run:  docker compose -f docker-compose.spark.yml run --rm spark python databricks/notebooks/silver/transform_logistics.py
Add --reprocess to rebuild from all Bronze batches.
"""
import sys

from lakehouse.paths import silver_path
from lakehouse.pipeline import run_simple
from lakehouse.spark_session import get_spark
from lakehouse.transforms import logistics as L


def main() -> None:
    reprocess = "--reprocess" in sys.argv
    spark = get_spark("silver_logistics")
    read_silver = lambda t: spark.read.format("delta").load(silver_path(t))  # noqa: E731

    run_simple(spark, "ports", L.transform_ports, L.validate_ports,
               "ports", ["port_id"], L.PORT_COLUMNS, reprocess)
    run_simple(spark, "suppliers", L.transform_suppliers, L.validate_suppliers,
               "suppliers", ["supplier_id"], L.SUPPLIER_COLUMNS, reprocess)

    run_simple(spark, "shipments", L.transform_shipments, L.validate_shipments,
               "shipments", ["shipment_id"], L.SHIPMENT_COLUMNS, reprocess,
               suppliers=read_silver("suppliers"), ports=read_silver("ports"))
    run_simple(spark, "shipment_events", L.transform_events, L.validate_events,
               "shipment_events", ["shipment_id", "event_type", "event_timestamp"],
               L.EVENT_COLUMNS, reprocess, shipments=read_silver("shipments"))


if __name__ == "__main__":
    main()
