
"""Configuration for NASA POWER climate data ingestion."""

BASE_URL = (
    "https://power.larc.nasa.gov/"
    "api/temporal/daily/point"
)

COMMUNITY = "AG"
TIME_STANDARD = "UTC"
OUTPUT_FORMAT = "JSON"

START_DATE = "19810101"
END_DATE = "20241231"

PARAMETERS = [
    "T2M",
    "T2M_MAX",
    "T2M_MIN",
    "PRECTOTCORR",
    "RH2M",
]

CITIES = {
    "ibadan": {
        "name": "Ibadan",
        "state": "Oyo",
        "latitude": 7.3775,
        "longitude": 3.9470,
    },
    "lagos": {
        "name": "Lagos",
        "state": "Lagos",
        "latitude": 6.5244,
        "longitude": 3.3792,
    },
    "abuja": {
        "name": "Abuja",
        "state": "FCT",
        "latitude": 9.0765,
        "longitude": 7.3986,
    },
    "kano": {
        "name": "Kano",
        "state": "Kano",
        "latitude": 12.0022,
        "longitude": 8.5920,
    },
    "kaduna": {
        "name": "Kaduna",
        "state": "Kaduna",
        "latitude": 10.5105,
        "longitude": 7.4165,
    },
    "maiduguri": {
        "name": "Maiduguri",
        "state": "Borno",
        "latitude": 11.8311,
        "longitude": 13.1510,
    },
    "enugu": {
        "name": "Enugu",
        "state": "Enugu",
        "latitude": 6.4584,
        "longitude": 7.5464,
    },
    "port_harcourt": {
        "name": "Port Harcourt",
        "state": "Rivers",
        "latitude": 4.8156,
        "longitude": 7.0498,
    },
}
