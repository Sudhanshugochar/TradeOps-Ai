from data_sources.synthetic_generators.generate_synthetic import build_dataset


def test_shipment_invariants():
    d = build_dataset(300)
    sup_ids = {s["supplier_id"] for s in d["suppliers"]}
    ids = [s["shipment_id"] for s in d["shipments"]]
    assert len(ids) == len(set(ids))
    for s in d["shipments"]:
        assert s["supplier_id"] in sup_ids
        assert s["origin_port_id"] != s["destination_port_id"]
        assert s["expected_arrival_date"] > s["departure_date"]
        if s["actual_arrival_date"] is not None:
            assert s["actual_arrival_date"] >= s["departure_date"]


def test_demo_shipment_sh003():
    d = build_dataset(50)
    sh = next(s for s in d["shipments"] if s["shipment_id"] == "SH003")
    assert sh["origin_port_id"] == "QARLF" and sh["destination_port_id"] == "INDAH"
    assert sh["commodity_id"] == "LNG" and sh["cargo_value"] == 2400000.0
    assert sh["status"] == "In Transit"
    assert any(e["shipment_id"] == "SH003" for e in d["shipment_events"])
