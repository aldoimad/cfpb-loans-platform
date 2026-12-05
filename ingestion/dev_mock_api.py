"""Development / test double of the CFPB Complaint Database API.

Serves API-shaped JSON (Elasticsearch-style `hits`) built from a CFPB CSV file,
honouring the parameters the collector sends: date_received_min/max, product
(repeatable), frm, size. Used when the real API is unreachable (offline
development, CI, the sandbox used to build this project) and for fault
injection. It is NOT used in the scheduled production path.

    python -m ingestion.dev_mock_api --csv tests/fixtures/dev_sample.csv --port 8765
    CFPB_API_URL=http://localhost:8765/ python -m ingestion.api_collector ...

Fault injection: --fail-first N returns HTTP 503 for the first N requests.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

csv.field_size_limit(sys.maxsize)

CSV_TO_API = {
    "Date received": "date_received", "Product": "product", "Sub-product": "sub_product",
    "Issue": "issue", "Sub-issue": "sub_issue", "Company public response": "company_public_response",
    "Company": "company", "State": "state", "ZIP code": "zip_code", "Tags": "tags",
    "Submitted via": "submitted_via", "Date sent to company": "date_sent_to_company",
    "Company response to consumer": "company_response", "Timely response?": "timely",
    "Complaint ID": "complaint_id", "Consumer disputed?": "consumer_disputed",
}


def load_records(path: str, min_date: str | None = None) -> list[dict]:
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if min_date and row.get("Date received", "") < min_date:
                continue
            rec = {api: (row.get(col) or None) for col, api in CSV_TO_API.items() if col in row}
            for f in ("date_received", "date_sent_to_company"):
                if rec.get(f):
                    rec[f] = f"{rec[f]}T12:00:00-05:00"  # API returns timestamps
            out.append(rec)
    return out


def make_handler(records: list[dict], fail_first: int):
    state = {"requests": 0}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            state["requests"] += 1
            if state["requests"] <= fail_first:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"temporarily unavailable (injected)")
                return
            q = parse_qs(urlparse(self.path).query)
            if q.get("format", [""])[0] not in ("", "csv"):
                self.send_response(404)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"detail":"Not found."}')  # same as the real API
                return
            dmin = q.get("date_received_min", [""])[0]
            dmax = q.get("date_received_max", ["9999"])[0]
            products = set(q.get("product", []))
            size = int(q.get("size", ["25"])[0])
            sel = [r for r in records
                   if dmin <= (r.get("date_received") or "")[:10] <= dmax
                   and (not products or r.get("product") in products)]
            def num(r):
                v = str(r.get("complaint_id") or "")
                return int(v) if v.isdigit() else 0
            sel.sort(key=lambda r: (r.get("date_received") or "", num(r)), reverse=True)
            sk = lambda r: f"{(r.get('date_received') or '')[:10]}_{num(r):012d}"
            after = q.get("search_after", [None])[0]
            if after:
                sel_page = [r for r in sel if sk(r) < after][:min(size, 100)]
            else:
                sel_page = sel[:min(size, 100)]  # like the real API: offsets are not honoured
            body = {"hits": {"total": {"value": len(sel), "relation": "eq"},
                             "hits": [{"_source": r, "sort": sk(r).split("_")} for r in sel_page]}}
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return Handler


def serve(csv_path: str, port: int, fail_first: int = 0, min_date: str | None = None):
    records = load_records(csv_path, min_date)
    httpd = ThreadingHTTPServer(("127.0.0.1", port), make_handler(records, fail_first))
    print(f"mock CFPB API on http://127.0.0.1:{port}/ serving {len(records)} records", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--fail-first", type=int, default=0)
    ap.add_argument("--min-date", help="only load records received on/after this date")
    a = ap.parse_args()
    serve(a.csv, a.port, a.fail_first, a.min_date)