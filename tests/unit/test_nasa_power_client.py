
"""Unit tests for the NASA POWER API client."""

from unittest.mock import Mock

import pytest
import requests
from urllib3.util.retry import Retry

from src.ingestion.nasa_power.client import (
    create_session,
    fetch_point,
    validate_response,
)


PARAMETERS = [
    "T2M",
    "T2M_MAX",
    "T2M_MIN",
    "PRECTOTCORR",
    "RH2M",
]


def sample_payload():
    """Create a realistic, simplified NASA POWER response."""

    dates = [
        "20240101",
        "20240102",
        "20240103",
        "20240104",
        "20240105",
        "20240106",
        "20240107",
    ]

    return {
        "properties": {
            "parameter": {
                parameter: {
                    date: 25.0 for date in dates
                }
                for parameter in PARAMETERS
            }
        }
    }


def mock_session(payload=None):
    """Create a mocked HTTP session."""

    session = Mock()
    response = Mock()

    response.json.return_value = (
        payload if payload is not None else sample_payload()
    )

    response.raise_for_status.return_value = None
    session.get.return_value = response

    return session


def test_validate_response_accepts_valid_payload():
    validate_response(sample_payload(), PARAMETERS)


def test_validate_response_rejects_missing_parameter():
    payload = sample_payload()
    del payload["properties"]["parameter"]["RH2M"]

    with pytest.raises(ValueError, match="Missing requested parameters"):
        validate_response(payload, PARAMETERS)


def test_validate_response_rejects_invalid_date():
    payload = sample_payload()

    payload["properties"]["parameter"]["T2M"] = {
        "invalid-date": 25.0
    }

    with pytest.raises(ValueError, match="Invalid date keys"):
        validate_response(payload, PARAMETERS)


def test_validate_response_rejects_empty_observations():
    payload = sample_payload()
    payload["properties"]["parameter"]["T2M"] = {}

    with pytest.raises(ValueError, match="No observations"):
        validate_response(payload, PARAMETERS)


def test_fetch_point_accepts_valid_coordinates_and_dates():
    session = mock_session()

    result = fetch_point(
        latitude=7.3775,
        longitude=3.9470,
        start_date="20240101",
        end_date="20240107",
        session=session,
    )

    assert "properties" in result
    session.get.assert_called_once()

    request_kwargs = session.get.call_args.kwargs

    assert request_kwargs["timeout"] == 30
    assert request_kwargs["params"]["latitude"] == 7.3775
    assert request_kwargs["params"]["longitude"] == 3.9470


@pytest.mark.parametrize(
    "latitude, longitude",
    [
        (91, 3.9470),
        (-91, 3.9470),
        (7.3775, 181),
        (7.3775, -181),
    ],
)
def test_fetch_point_rejects_invalid_coordinates(
    latitude,
    longitude,
):
    with pytest.raises(ValueError):
        fetch_point(
            latitude=latitude,
            longitude=longitude,
            start_date="20240101",
            end_date="20240107",
            session=mock_session(),
        )


@pytest.mark.parametrize(
    "start_date, end_date",
    [
        ("2024-01-01", "20240107"),
        ("20240101", "2024-01-07"),
        ("invalid", "20240107"),
    ],
)
def test_fetch_point_rejects_invalid_date_format(
    start_date,
    end_date,
):
    with pytest.raises(ValueError, match="YYYYMMDD"):
        fetch_point(
            latitude=7.3775,
            longitude=3.9470,
            start_date=start_date,
            end_date=end_date,
            session=mock_session(),
        )


def test_fetch_point_rejects_start_date_after_end_date():
    with pytest.raises(ValueError, match="cannot be later"):
        fetch_point(
            latitude=7.3775,
            longitude=3.9470,
            start_date="20240110",
            end_date="20240101",
            session=mock_session(),
        )


def test_fetch_point_rejects_empty_parameters():
    with pytest.raises(ValueError, match="At least one parameter"):
        fetch_point(
            latitude=7.3775,
            longitude=3.9470,
            start_date="20240101",
            end_date="20240107",
            parameters=[],
            session=mock_session(),
        )


def test_fetch_point_propagates_http_errors():
    session = mock_session()

    session.get.return_value.raise_for_status.side_effect = (
        requests.HTTPError("Server error")
    )

    with pytest.raises(requests.HTTPError):
        fetch_point(
            latitude=7.3775,
            longitude=3.9470,
            start_date="20240101",
            end_date="20240107",
            session=session,
        )


def test_fetch_point_rejects_invalid_json():
    session = mock_session()

    session.get.return_value.json.side_effect = ValueError(
        "Invalid JSON"
    )

    with pytest.raises(ValueError, match="invalid JSON"):
        fetch_point(
            latitude=7.3775,
            longitude=3.9470,
            start_date="20240101",
            end_date="20240107",
            session=session,
        )


def test_create_session_has_retry_configuration():
    session = create_session()

    adapter = session.get_adapter(
        "https://power.larc.nasa.gov/"
    )

    retry = adapter.max_retries

    assert isinstance(retry, Retry)
    assert retry.total == 4
    assert retry.connect == 4
    assert retry.read == 4
    assert retry.status == 4
    assert 429 in retry.status_forcelist
    assert 503 in retry.status_forcelist

    session.close()
