
"""Live integration tests for NASA POWER."""

import pytest

from src.ingestion.nasa_power.client import fetch_point
from src.ingestion.nasa_power.config import (
    CITIES,
    PARAMETERS,
)


@pytest.mark.live
def test_ibadan_live_api_request():
    """Test a real seven-day NASA POWER request for Ibadan."""

    city = CITIES["ibadan"]

    result = fetch_point(
        latitude=city["latitude"],
        longitude=city["longitude"],
        start_date="20240101",
        end_date="20240107",
    )

    observations = result["properties"]["parameter"]

    # Confirm that every requested parameter was returned.
    assert set(PARAMETERS).issubset(observations.keys())

    # Confirm that all five parameters have seven daily observations.
    for parameter in PARAMETERS:
        assert len(observations[parameter]) == 7

    # Confirm that the requested date range was returned.
    for parameter in PARAMETERS:
        dates = sorted(observations[parameter].keys())

        assert dates[0] == "20240101"
        assert dates[-1] == "20240107"

    print("\nNASA POWER LIVE TEST PASSED")
    print("Location: Ibadan")
    print("Period: 1–7 January 2024")
    print(f"Parameters: {PARAMETERS}")
