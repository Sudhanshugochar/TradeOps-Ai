"""Reference commodities. synthetic_usd_per_tonne is only used to size synthetic cargo values."""

COMMODITIES = [
    {"commodity_id": "CRUDE", "commodity_name": "Crude oil", "category": "Energy", "measurement_unit": "barrel", "synthetic_usd_per_tonne": 550},
    {"commodity_id": "LNG", "commodity_name": "Liquefied natural gas", "category": "Energy", "measurement_unit": "MMBtu", "synthetic_usd_per_tonne": 450},
    {"commodity_id": "COAL", "commodity_name": "Coal", "category": "Energy", "measurement_unit": "tonne", "synthetic_usd_per_tonne": 120},
    {"commodity_id": "COPPER", "commodity_name": "Copper", "category": "Metals", "measurement_unit": "tonne", "synthetic_usd_per_tonne": 9000},
    {"commodity_id": "ALUM", "commodity_name": "Aluminium", "category": "Metals", "measurement_unit": "tonne", "synthetic_usd_per_tonne": 2500},
    {"commodity_id": "ZINC", "commodity_name": "Zinc", "category": "Metals", "measurement_unit": "tonne", "synthetic_usd_per_tonne": 2800},
    {"commodity_id": "NICKEL", "commodity_name": "Nickel", "category": "Metals", "measurement_unit": "tonne", "synthetic_usd_per_tonne": 16000},
]
