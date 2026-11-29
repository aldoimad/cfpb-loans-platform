"""Collector tests: known date window, pagination, timeout/HTTP failure, empty
response, repeated request, high-water-mark rules."""
from datetime import date

import pytest
import requests
import responses

from ingestion import api_collector as C
from ingestion.common import get_high_water_mark, set_high_water_mark

URL = "https://api.example.test/v1/"


def page(records, total):
    return {"hits": {"total": {"value": total}, "hits": [{"_source": r} for r in records]}}


def rec(i, day="2026-11-20"):
    return {"complaint_id": str(i), "date_received": f"{day}T12:00:00-05:00", "product": "Vehicle loan or lease"}


def client(**kw):
    return C.CFPBApiClient(URL, timeout=2, max_retries=kw.get("max_retries", 2), backoff_base=0.01)


# ------------------------------------------------------------------ window logic
def test_window_uses_overlap_and_cap():
    s, e = C.compute_window("2026-11-20", date(2026, 11, 29), overlap_days=5, max_window_days=7)
    assert (s, e) == (date(2026, 11, 15), date(2026, 11, 27))
    s, e = C.compute_window("2026-11-20", date(2026, 11, 22), 5, 7)
    assert e == date(2026, 11, 22)  # never beyond today


def test_window_requires_hwm_or_explicit_bounds():
    with pytest.raises(C.CollectorError):
        C.compute_window(None, date(2026, 11, 29), 5, 7)
    assert C.compute_window(None, date(2026, 11, 29), 5, 7, "2026-01-01", "2026-01-03") == \
        (date(2026, 1, 1), date(2026, 1, 3))


def test_known_window_request_parameters():
    params = dict((k, v) for k, v in C.CFPBApiClient.build_params("2026-11-01", "2026-11-01", 100, 50))
    assert params["date_received_min"] == params["date_received_max"] == "2026-11-01"
    assert params["frm"] == "100" and params["size"] == "50" and params["no_aggs"] == "true"
    products = [v for k, v in C.CFPBApiClient.build_params("a", "b", 0, 1) if k == "product"]
    assert "Vehicle loan or lease" in products and len(products) == 3


# ------------------------------------------------------------------ HTTP behaviour
@responses.activate
def test_retry_after_timeout_then_success():
    responses.add(responses.GET, URL, body=requests.Timeout("slow"))
    responses.add(responses.GET, URL, json=page([rec(1)], 1))
    body, status, retries = client().get_page([])
    assert status == 200 and retries == 1


@responses.activate
def test_retryable_http_error_exhausts_retries():
    for _ in range(3):
        responses.add(responses.GET, URL, status=503)
    with pytest.raises(C.CollectorError) as ei:
        client(max_retries=2).get_page([])
    assert ei.value.retries == 2 and len(responses.calls) == 3


@responses.activate
def test_non_retryable_http_error_fails_immediately():
    responses.add(responses.GET, URL, status=400, body="bad request")
    with pytest.raises(C.CollectorError):
        client().get_page([])
    assert len(responses.calls) == 1


def test_parse_hits_variants_and_malformed():
    import json
    recs, total = C.parse_hits(json.dumps(page([rec(1), rec(2)], 2)).encode())
    assert total == 2 and recs[0]["complaint_id"] == "1"
    assert C.parse_hits(b'{"hits":{"total":0,"hits":[]}}') == ([], 0)
    with pytest.raises(ValueError):
        C.parse_hits(b'{"unexpected": true}')


# ------------------------------------------------------------------ full runs
@responses.activate
def test_pagination_raw_storage_and_hwm(env):
    # 1 day window, 120 records, page size 50 -> 3 pages
    allrecs = [rec(i) for i in range(120)]

    def cb(request):
        frm = int(request.params["frm"])
        import json
        return 200, {}, json.dumps(page(allrecs[frm:frm + 50], 120))
    responses.add_callback(responses.GET, URL, callback=cb)
    set_high_water_mark(env.db, "2026-11-20", "seed")
    from config.settings import get_settings
    s = get_settings()
    doc = C.collect(today=date(2026, 11, 20), client=client(), store=env.store, db=env.db)
    assert doc["status"] == "success"
    # window = hwm-5 .. min(today, hwm+10) = 11-15..11-20: 6 days; only requests for 11-20 return data
    # (the callback returns the same data for every day, so 6 x 3 pages)
    assert doc["pages"] == 18 and doc["record_count"] == 720
    keys = env.store.list(doc["raw_prefix"])
    assert len([k for k in keys if "/response_" in k]) == 18 and any(k.endswith("manifest.json") for k in keys)
    assert get_high_water_mark(env.db)["value"] == "2026-11-20"
    assert s.api_page_size == 50


@responses.activate
def test_empty_response_is_success_empty_and_stored(env):
    responses.add(responses.GET, URL, json=page([], 0))
    doc = C.collect("2026-11-01", "2026-11-02", today=date(2026, 11, 29), client=client(),
                    store=env.store, db=env.db)
    assert doc["status"] == "success_empty" and doc["pages"] == 2 and doc["record_count"] == 0
    assert len([k for k in env.store.list(doc["raw_prefix"]) if "/response_" in k]) == 2


@responses.activate
def test_failed_run_does_not_advance_hwm(env):
    for _ in range(10):
        responses.add(responses.GET, URL, status=500)
    set_high_water_mark(env.db, "2026-11-20", "seed")
    doc = C.collect(today=date(2026, 11, 29), client=client(max_retries=1), store=env.store, db=env.db)
    assert doc["status"] == "failed" and doc["retry_count"] == 1
    assert get_high_water_mark(env.db)["value"] == "2026-11-20"
    assert env.db.ingestion_runs.find_one({"_id": doc["_id"]})["status"] == "failed"


@responses.activate
def test_malformed_payload_fails_run_but_raw_is_kept(env):
    responses.add(responses.GET, URL, body=b"<html>maintenance</html>", status=200)
    doc = C.collect("2026-11-01", "2026-11-01", today=date(2026, 11, 29), client=client(),
                    store=env.store, db=env.db)
    assert doc["status"] == "failed"
    assert len(doc["raw_object_paths"]) == 1  # stored before parsing


@responses.activate
def test_repeated_request_creates_separate_run_and_raw_prefix(env):
    responses.add(responses.GET, URL, json=page([rec(1)], 1))
    a = C.collect("2026-11-20", "2026-11-20", today=date(2026, 11, 29), client=client(), store=env.store, db=env.db)
    b = C.collect("2026-11-20", "2026-11-20", today=date(2026, 11, 29), client=client(), store=env.store, db=env.db)
    assert a["_id"] != b["_id"] and a["raw_prefix"] != b["raw_prefix"]
    assert env.db.ingestion_runs.count_documents({"run_type": "api_incremental"}) == 2


def test_raw_store_is_write_once(env):
    env.store.put_bytes("raw/x.json", b"1")
    assert env.store.put_bytes("raw/x.json", b"1") == "skipped_identical"
    with pytest.raises(FileExistsError):
        env.store.put_bytes("raw/x.json", b"2")
