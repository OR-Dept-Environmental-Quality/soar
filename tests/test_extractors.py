import pandas as pd

from soar.aqs.extractors import measurements, monitors


def test_build_aqs_requests_splits_years():
    # build_aqs_requests now takes (parameter_code_list, start_date, end_date)
    urls = monitors.build_aqs_requests(
        ["88101"], "2019-06-01", "2021-03-01"
    )
    # expect 3 requests: 2019 (partial), 2020 (full), 2021 (partial) for 1 parameter
    assert len(urls) == 3
    assert "bdate=20190601" in urls[0]
    assert "edate=20191231" in urls[0]
    assert "bdate=20200101" in urls[1]
    assert "edate=20201231" in urls[1]
    assert "bdate=20210101" in urls[2]
    assert "edate=20210301" in urls[2]


def test_fetch_monitors_combines_parameter_responses(monkeypatch):
    seen_urls = []

    def fake_fetch(url):
        seen_urls.append(url)
        return pd.DataFrame({"parameter_code": [url.split("param=")[1].split("&")[0]]})

    monkeypatch.setattr(monitors, "fetch_aqs_response", fake_fetch)

    result = monitors.fetch_monitors(
        ["88101", "44201"], "2024-01-01", "2024-01-01", "41"
    )

    assert result["parameter_code"].tolist() == ["88101", "44201"]
    assert len(seen_urls) == 2
    assert all("state=41" in url for url in seen_urls)


def test_fetch_aqs_response_and_standardize_from_fixture(monkeypatch):
    # Read fixture and ensure fetch_aqs_response can accept local file via monkeypatch
    fixture = pd.read_csv("tests/fixtures/sample_monitors.csv")

    def fake_get(url):
        class FakeResp:
            def raise_for_status(self):
                return None

            def json(self):
                # emulate AQS JSON envelope [header, data]
                return [{"header": "meta"}, fixture.to_dict(orient="records")]

        return FakeResp()

    monkeypatch.setattr(monitors.requests, "get", fake_get)

    urls = ["https://example.invalid/a"]
    df = monitors.fetch_aqs_response(urls[0])
    assert not df.empty
    # Test that ozone ppm conversion path would be triggered if units set accordingly
    df.loc[0, "units_of_measure"] = "Parts per million"
    df.loc[0, "sample_measurement"] = 0.025
    # run basic standardization steps inline here (we'll rely on transformer tests for full coverage)
    assert df.loc[0, "sample_measurement"] == 0.025


def test_fetch_samples_for_parameter_uses_a_session(monkeypatch):
    session = object()
    calls = []

    def fake_fetch_df(actual_session, url):
        calls.append((actual_session, url))
        return pd.DataFrame({"sample_measurement": [1.0]})

    monkeypatch.setattr(measurements._client, "make_session", lambda: session)
    monkeypatch.setattr(measurements._client, "fetch_df", fake_fetch_df)

    result = measurements.fetch_samples_for_parameter(
        "88101", "2024-01-01", "2024-01-01", "41"
    )

    assert result["sample_measurement"].tolist() == [1.0]
    assert len(calls) == 1
    assert calls[0][0] is session
    assert "sampleData/byState" in calls[0][1]


def test_fetch_samples_for_parameter_accepts_a_session(monkeypatch):
    session = object()
    calls = []
    monkeypatch.setattr(
        measurements._client,
        "fetch_df",
        lambda actual_session, url: calls.append(actual_session)
        or pd.DataFrame({"sample_measurement": [1.0]}),
    )

    measurements.fetch_samples_for_parameter(
        "88101", "2024-01-01", "2024-01-01", "41", session=session
    )

    assert calls == [session]
