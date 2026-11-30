
"""NASA POWER Daily Point API client."""

from __future__ import annotations

import re
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.ingestion.nasa_power.config import (
    BASE_URL,
    COMMUNITY,
    OUTPUT_FORMAT,
    PARAMETERS,
    TIME_STANDARD,
)


def create_session() -> requests.Session:
    """Create an HTTP session with retry handling."""

    retry_strategy = Retry(
        total=4,
        connect=4,
        read=4,
        status=4,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
        raise_on_status=False,
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    session.headers.update({
        "User-Agent": "Nigeria-Agri-Climate-Pipeline/1.0"
    })

    return session


def validate_response(
    payload: dict[str, Any],
    expected_parameters: list[str],
) -> None:
    """Validate the structure of a NASA POWER JSON response."""

    if not isinstance(payload, dict):
        raise ValueError("API response must be a JSON object.")

    properties = payload.get("properties")

    if not isinstance(properties, dict):
        raise ValueError("Response is missing the properties section.")

    parameter_data = properties.get("parameter")

    if not isinstance(parameter_data, dict):
        raise ValueError("Response is missing properties.parameter.")

    missing_parameters = [
        parameter
        for parameter in expected_parameters
        if parameter not in parameter_data
    ]

    if missing_parameters:
        raise ValueError(
            f"Missing requested parameters: {missing_parameters}"
        )

    for parameter in expected_parameters:
        observations = parameter_data[parameter]

        if not isinstance(observations, dict):
            raise ValueError(
                f"Invalid observations for parameter: {parameter}"
            )

        if not observations:
            raise ValueError(
                f"No observations returned for parameter: {parameter}"
            )

        invalid_dates = [
            date
            for date in observations
            if not re.fullmatch(r"\d{8}", str(date))
        ]

        if invalid_dates:
            raise ValueError(
                f"Invalid date keys for {parameter}: {invalid_dates[:5]}"
            )


def fetch_point(
    latitude: float,
    longitude: float,
    start_date: str,
    end_date: str,
    parameters: list[str] | None = None,
    session: requests.Session | None = None,
    timeout: int = 30,
) -> dict[str, Any]:
    """
    Fetch daily climate observations for one geographic point.

    Dates must use YYYYMMDD format.
    """

    selected_parameters = (
    PARAMETERS if parameters is None else parameters
)

    if not -90 <= latitude <= 90:
        raise ValueError("Latitude must be between -90 and 90.")

    if not -180 <= longitude <= 180:
        raise ValueError("Longitude must be between -180 and 180.")

    if not re.fullmatch(r"\d{8}", start_date):
        raise ValueError("start_date must use YYYYMMDD format.")

    if not re.fullmatch(r"\d{8}", end_date):
        raise ValueError("end_date must use YYYYMMDD format.")

    if start_date > end_date:
        raise ValueError("start_date cannot be later than end_date.")

    if not selected_parameters:
        raise ValueError("At least one parameter must be requested.")

    request_parameters = {
        "parameters": ",".join(selected_parameters),
        "community": COMMUNITY,
        "longitude": longitude,
        "latitude": latitude,
        "start": start_date,
        "end": end_date,
        "format": OUTPUT_FORMAT,
        "time-standard": TIME_STANDARD,
    }

    active_session = session or create_session()

    response = active_session.get(
        BASE_URL,
        params=request_parameters,
        timeout=timeout,
    )

    response.raise_for_status()

    try:
        payload = response.json()
    except ValueError as exc:
        raise ValueError("NASA POWER returned invalid JSON.") from exc

    validate_response(payload, selected_parameters)

    return payload
