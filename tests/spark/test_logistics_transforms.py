import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from lakehouse.io import read_json_batches  # noqa: E402
from lakehouse.transforms import logistics as L  # noqa: E402


def _raw(spark, write_batch, dataset, payload):
    path = write_batch(dataset, "b1", payload)
    return (read_json_batches(spark, [path])
            .withColumn("ingested_at", F.lit("2026-12-22 07:00:00").cast("timestamp")))


def test_ports_validation(spark, write_batch):
    raw = _raw(spark, write_batch, "ports", [
        {"port_id": "A", "port_name": "A", "country": "X", "latitude": 10, "longitude": 20},
        {"port_id": "B", "port_name": "B", "country": "X", "latitude": 95, "longitude": 20},
        {"port_id": "C", "port_name": "C", "country": "X", "latitude": None, "longitude": 20}])
    got = {r.port_id: r.reject_reason for r in L.validate_ports(L.transform_ports(raw)).collect()}
    assert got == {"A": None, "B": "coordinates_out_of_range", "C": "missing_coordinates"}


def test_suppliers_on_time_rate_and_validation(spark, write_batch):
    base = {"supplier_name": "n", "country": "c", "commodity_category": "Energy", "completed_orders": 1,
            "avg_delivery_days": 5, "contract_value": 1.0, "is_synthetic": True}
    raw = _raw(spark, write_batch, "suppliers", [
        {**base, "supplier_id": "S1", "total_orders": 100, "delayed_orders": 20, "supplier_performance_score": 80},
        {**base, "supplier_id": "S2", "total_orders": 10, "delayed_orders": 20, "supplier_performance_score": 80},
        {**base, "supplier_id": "S3", "total_orders": 10, "delayed_orders": 1, "supplier_performance_score": 180}])
    rows = {r.supplier_id: r for r in L.validate_suppliers(L.transform_suppliers(raw)).collect()}
    assert rows["S1"].on_time_delivery_rate == 0.8 and rows["S1"].reject_reason is None
    assert rows["S2"].reject_reason == "delayed_exceeds_total"
    assert rows["S3"].reject_reason == "score_out_of_range"


def _shipment(sid, **over):
    rec = {"shipment_id": sid, "vessel_id": "V1", "commodity_id": "LNG", "supplier_id": "S1",
           "origin_port_id": "A", "destination_port_id": "B", "quantity": 100.0, "quantity_unit": "tonne",
           "cargo_value": 5000.0, "currency": "USD", "departure_date": "2026-12-01T00:00:00+00:00",
           "expected_arrival_date": "2026-12-10T00:00:00+00:00", "actual_arrival_date": None,
           "status": "In Transit", "distance_km": 10.0, "vessel_speed_knots": 12.0,
           "transportation_cost": 1.0, "delay_hours": None, "is_synthetic": True}
    rec.update(over)
    return rec


def test_shipment_rules_and_referential_integrity(spark, write_batch):
    ships = [_shipment("OK"),
             _shipment("BAD_DATES", expected_arrival_date="2026-11-30T00:00:00+00:00"),
             _shipment("NO_SUP", supplier_id="ZZZ"),
             _shipment("NO_PORT", destination_port_id="QQQ"),
             _shipment("SAME", destination_port_id="A"),
             _shipment("QTY", quantity=0),
             _shipment("ACT", actual_arrival_date="2026-11-01T00:00:00+00:00"),
             _shipment("STATUS", status="Sailing")]
    raw = _raw(spark, write_batch, "shipments", ships)
    suppliers = spark.createDataFrame([("S1",)], ["supplier_id"])
    ports = spark.createDataFrame([("A",), ("B",)], ["port_id"])
    got = {r.shipment_id: r.reject_reason
           for r in L.validate_shipments(L.transform_shipments(raw), suppliers, ports).collect()}
    assert got == {"OK": None, "BAD_DATES": "arrival_before_departure", "NO_SUP": "unknown_supplier",
                   "NO_PORT": "unknown_destination_port", "SAME": "same_origin_destination",
                   "QTY": "invalid_quantity", "ACT": "actual_before_departure",
                   "STATUS": "invalid_status"}


def test_events_checked_against_shipments(spark, write_batch):
    ev = lambda sid, typ="Departed", lat=1.0: {  # noqa: E731
        "shipment_id": sid, "event_type": typ, "event_timestamp": "2026-12-02T00:00:00+00:00",
        "latitude": lat, "longitude": 2.0, "description": "d", "is_simulated": True}
    raw = _raw(spark, write_batch, "shipment_events",
               [ev("SH1"), ev("GHOST"), ev("SH1", typ="Teleported"), ev("SH1", lat=123.0)])
    shipments = spark.createDataFrame([("SH1",)], ["shipment_id"])
    reasons = sorted(str(r.reject_reason) for r in
                     L.validate_events(L.transform_events(raw), shipments).collect())
    assert reasons == sorted(["None", "unknown_shipment", "invalid_event_type", "coordinates_out_of_range"])
