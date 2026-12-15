from datetime import datetime, timezone

import pytest
import requests

from soar.aqs import _client
from soar.envista import _env_client


class DummyResp:
    def __init__(self, status_code=500, headers=None, content=b"{}"):
        self.status_code = status_code
        self.headers = headers or {}
        self._content = content

    def raise_for_status(self):
        if 400 <= self.status_code:
            raise requests.exceptions.HTTPError(response=self)

    def json(self):
        return {"status": "error"}


class DummySession:
    def __init__(self, responses):
        self._responses = list(responses)

    def get(self, url, timeout=None):
        if not self._responses:
            return DummyResp(status_code=200, content=b"[]")
        return self._responses.pop(0)


def test_circuit_opens_after_consecutive_server_errors(tmp_path, monkeypatch):
    # ensure a clean health file location
    monkeypatch.setattr(
        _client, "_health_path", lambda: str(tmp_path / "aqs_health.json")
    )

    # Six retries require seven server-error responses before the request fails.
    responses = [DummyResp(500) for _ in range(7)]
    session = DummySession(responses)

    # first call should raise after retries and increment failures
    with pytest.raises(RuntimeError):
        _client.fetch_json(session, "https://example.invalid/api")

    # circuit should now be open
    assert _client.circuit_is_open() is True

    # subsequent call should raise early due to open circuit
    with pytest.raises(RuntimeError):
        _client.fetch_json(session, "https://example.invalid/api")


def test_reset_circuit_allows_requests(tmp_path, monkeypatch):
    monkeypatch.setattr(
        _client, "_health_path", lambda: str(tmp_path / "aqs_health.json")
    )
    # write a health file with high consecutive_failures and recent opened_at
    now = datetime.now(timezone.utc).isoformat()
    _client._write_health({"consecutive_failures": 10, "opened_at": now})
    assert _client.circuit_is_open() is True

    # reset
    _client._reset_circuit()
    assert _client.circuit_is_open() is False


def test_envista_no_content_is_not_parsed_as_json(monkeypatch):
    response = requests.Response()
    response.status_code = 204
    response._content = b""
    session = DummySession([response])
    resets = []
    monkeypatch.setattr(_env_client, "circuit_is_open", lambda: False)
    monkeypatch.setattr(_env_client, "_sleep_if_needed", lambda: None)
    monkeypatch.setattr(_env_client, "_reset_circuit", lambda: resets.append(True))

    assert _env_client.fetch_json(session, "https://example.invalid/api") is None
    assert resets == [True]


def test_envista_invalid_json_is_still_an_error(monkeypatch):
    response = requests.Response()
    response.status_code = 200
    response._content = b""
    session = DummySession([response])
    monkeypatch.setattr(_env_client, "circuit_is_open", lambda: False)
    monkeypatch.setattr(_env_client, "_sleep_if_needed", lambda: None)
    monkeypatch.setattr(_env_client, "_reset_circuit", lambda: None)
    monkeypatch.setattr(_env_client, "_ENV_RETRIES", 0)

    with pytest.raises(requests.exceptions.JSONDecodeError):
        _env_client.fetch_json(session, "https://example.invalid/api")
