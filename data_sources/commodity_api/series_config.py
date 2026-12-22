"""Which price series we pull, and how they map to our commodities."""

# EIA API v2 - daily energy spot prices (US government source)
EIA_SERIES = [
    {"route": "petroleum/pri/spt", "series": "RWTC", "commodity_id": "CRUDE",
     "commodity_name": "Crude oil", "category": "Energy", "benchmark": "WTI Cushing spot",
     "currency": "USD", "unit": "barrel", "frequency": "daily"},
    {"route": "petroleum/pri/spt", "series": "RBRTE", "commodity_id": "CRUDE",
     "commodity_name": "Crude oil", "category": "Energy", "benchmark": "Brent Europe spot",
     "currency": "USD", "unit": "barrel", "frequency": "daily"},
    {"route": "natural-gas/pri/fut", "series": "RNGWHHD", "commodity_id": "NATGAS",
     "commodity_name": "Natural gas", "category": "Energy", "benchmark": "Henry Hub spot",
     "currency": "USD", "unit": "MMBtu", "frequency": "daily"},
]

# FRED - monthly global commodity prices (IMF series republished by the St. Louis Fed)
FRED_SERIES = [
    {"series_id": "PNGASJPUSDM", "commodity_id": "LNG", "commodity_name": "Liquefied natural gas",
     "category": "Energy", "benchmark": "Global price of LNG, Asia", "currency": "USD",
     "unit": "MMBtu", "frequency": "monthly"},
    {"series_id": "PCOALAUUSDM", "commodity_id": "COAL", "commodity_name": "Coal",
     "category": "Energy", "benchmark": "Global price of Coal, Australia", "currency": "USD",
     "unit": "tonne", "frequency": "monthly"},
    {"series_id": "PCOPPUSDM", "commodity_id": "COPPER", "commodity_name": "Copper",
     "category": "Metals", "benchmark": "Global price of Copper", "currency": "USD",
     "unit": "tonne", "frequency": "monthly"},
    {"series_id": "PALUMUSDM", "commodity_id": "ALUM", "commodity_name": "Aluminium",
     "category": "Metals", "benchmark": "Global price of Aluminum", "currency": "USD",
     "unit": "tonne", "frequency": "monthly"},
    {"series_id": "PZINCUSDM", "commodity_id": "ZINC", "commodity_name": "Zinc",
     "category": "Metals", "benchmark": "Global price of Zinc", "currency": "USD",
     "unit": "tonne", "frequency": "monthly"},
    {"series_id": "PNICKUSDM", "commodity_id": "NICKEL", "commodity_name": "Nickel",
     "category": "Metals", "benchmark": "Global price of Nickel", "currency": "USD",
     "unit": "tonne", "frequency": "monthly"},
]
