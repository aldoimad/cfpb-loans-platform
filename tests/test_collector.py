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
    params = dict(C.CFPBApiClient.build_params("2026-11-01", "2026-11-01", 500, ["Vehicle loan or lease"]))
    assert params["date_received_min"] == params["date_received_max"] == "2026-11-01"
    assert params["size"] == "100"            # API maximum, larger requests are clamped
    assert "format" not in params             # format=json makes the real API answer 404
    assert "frm" not in params and params["no_aggs"] == "true"
    paged = dict(C.CFPBApiClient.build_params("a", "b", 100, ["x"], search_after="2026-11-01_000000000123", frm=100))
    assert paged["search_after"] == "2026-11-01_000000000123"
    assert len(C.API_PRODUCTS) == 3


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
    """250 hits for one product on one day: paged with search_after (test page size = 50)."""
    import json
    allrecs = [rec(i) for i in range(250, 0, -1)]
    for r in allrecs:
        r["_sort"] = ["2026-11-20", f"{int(r['complaint_id']):012d}"]

    def cb(request):
        q = request.params
        prod = q.get("product")
        sel = allrecs if prod == "Vehicle loan or lease" else []
        after = q.get("search_after")
        if after:
            sel = [r for r in sel if "_".join(r["_sort"]) < after]
        page_ = sel[:int(q["size"])]
        return 200, {}, json.dumps({"hits": {"total": {"value": len(allrecs) if prod == "Vehicle loan or lease" else 0},
                                             "hits": [{"_source": r, "sort": r["_sort"]} for r in page_]}})
    responses.add_callback(responses.GET, URL, callback=cb)
    doc = C.collect("2026-11-20", "2026-11-20", today=date(2026, 11, 29), client=client(), store=env.store, db=env.db)
    assert doc["status"] == "success" and doc["record_count"] == 250
    veh = [p for p in doc["pagination_state"] if p["product"] == "Vehicle loan or lease"]
    assert [p["returned"] for p in veh] == [50] * 5 and veh[1]["search_after"]
    assert doc["incomplete_slices"] == []
    assert len([k for k in env.store.list(doc["raw_prefix"]) if "/response_" in k]) == 7  # 5 + 1 + 1


@responses.activate
def test_slice_without_paging_support_is_flagged_incomplete(env):
    """If the API ignores paging (same first page again), the slice is flagged, not looped."""
    import json
    first = [rec(i) for i in range(100)]
    responses.add(responses.GET, URL, json={"hits": {"total": {"value": 150}, "hits": [{"_source": r} for r in first]}})
    doc = C.collect("2026-11-20", "2026-11-20", today=date(2026, 11, 29), client=client(), store=env.store, db=env.db)
    assert doc["status"] == "success"
    assert {s["product"] for s in doc["incomplete_slices"]} == set(C.API_PRODUCTS)


@responses.activate
def test_hwm_advances_after_scheduled_success(env):
    responses.add(responses.GET, URL, json=page([], 0))
    set_high_water_mark(env.db, "2026-11-20", "seed")
    doc = C.collect(today=date(2026, 11, 22), client=client(), store=env.store, db=env.db)
    assert doc["status"] == "success_empty"
    assert get_high_water_mark(env.db)["value"] == "2026-11-22"


@responses.activate
def test_empty_response_is_success_empty_and_stored(env):
    responses.add(responses.GET, URL, json=page([], 0))
    doc = C.collect("2026-11-01", "2026-11-02", today=date(2026, 11, 29), client=client(),
                    store=env.store, db=env.db)
    assert doc["status"] == "success_empty" and doc["pages"] == 6 and doc["record_count"] == 0  # 2 days x 3 products
    assert len([k for k in env.store.list(doc["raw_prefix"]) if "/response_" in k]) == 6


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
    assert len(doc["raw_object_paths"]) == 1  # stored before parsing (first slice)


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