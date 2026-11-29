"""Create the small development sample used for integration and tests.

Draws a reproducible random sample (fixed seed) from the official CSV:
in-scope vehicle/personal loan rows, excluded rows (payday, title, pawn) and
out-of-scope rows, then appends KNOWN BAD records so that every quality check
has something to detect:

  BAD-1  invalid date_received ("2023-02-30")
  BAD-2  missing Complaint ID
  BAD-3  exact duplicate of an in-scope row
  BAD-4  conflicting duplicate (same Complaint ID, different company response)
  BAD-5  negative receipt-to-referral interval
  BAD-6  invalid state code ("ZZ") and lower-case "yes" timely value
  BAD-7  date_received in the future
  BAD-8  non-numeric Complaint ID

Usage: python -m ingestion.make_dev_sample --csv <complaints.csv> --out tests/fixtures/dev_sample.csv
"""
from __future__ import annotations

import argparse
import csv
import random
import sys

csv.field_size_limit(sys.maxsize)

VEH = {"Vehicle loan or lease", "Consumer Loan"}
PER = {"Payday loan, title loan, or personal loan", "Payday loan, title loan, personal loan, or advance loan", "Payday loan"}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seed", type=int, default=6)
    ap.add_argument("--in-scope", type=int, default=2400)
    ap.add_argument("--other", type=int, default=600)
    a = ap.parse_args(argv)
    rnd = random.Random(a.seed)
    loan_rows, other_rows, header = [], [], None
    # reservoir sampling in one pass
    n_loan = n_other = 0
    with open(a.csv, newline="", encoding="utf-8") as fh:
        r = csv.reader(fh)
        header = next(r)
        pi = header.index("Product")
        for row in r:
            if row[pi] in VEH | PER:
                n_loan += 1
                if len(loan_rows) < a.in_scope:
                    loan_rows.append(row)
                elif (j := rnd.randrange(n_loan)) < a.in_scope:
                    loan_rows[j] = row
            else:
                n_other += 1
                if len(other_rows) < a.other:
                    other_rows.append(row)
                elif (j := rnd.randrange(n_other)) < a.other:
                    other_rows[j] = row
    H = {h: i for i, h in enumerate(header)}
    base = next(x for x in loan_rows if x[H["Product"]] == "Vehicle loan or lease" and x[H["Sub-product"]] == "Loan")

    def mk(**kw):
        row = list(base)
        for k, v in kw.items():
            row[H[k]] = v
        return row

    bad = [
        mk(**{"Complaint ID": "900000001", "Date received": "2023-02-30"}),
        mk(**{"Complaint ID": ""}),
        list(base),  # BAD-3 exact duplicate
        mk(**{"Company response to consumer": "Closed with monetary relief"}),  # BAD-4 conflicting duplicate
        mk(**{"Complaint ID": "900000005", "Date received": "2022-06-10", "Date sent to company": "2022-06-01"}),
        mk(**{"Complaint ID": "900000006", "State": "ZZ", "Timely response?": "yes"}),
        mk(**{"Complaint ID": "900000007", "Date received": "2099-01-01", "Date sent to company": "2099-01-02"}),
        mk(**{"Complaint ID": "ABC123"}),
    ]
    rows = loan_rows + other_rows + bad
    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    print(f"wrote {len(rows)} rows ({len(loan_rows)} loan-family, {len(other_rows)} other, {len(bad)} known-bad)"
          f" to {a.out}; base complaint id for duplicates = {base[H['Complaint ID']]}")


if __name__ == "__main__":
    main()
