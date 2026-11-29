# Metric definitions and analytical questions (Option 6)

All metrics are computed in MongoDB by the named pipelines in `database/queries.py`.
`analytics/analysis.py` and the dashboard call the same functions.

## Scope and periods

| Term | Definition |
|---|---|
| Vehicle loan group | `loan_group = "Vehicle loan"`: CFPB product *Vehicle loan or lease* (sub-products Loan, Lease) and pre-2017 *Consumer Loan* (Vehicle loan, Vehicle lease). |
| Personal loan group | `loan_group = "Personal loan"`: sub-products *Installment loan* and *Personal line of credit* under *Consumer Loan* (2012-17), *Payday loan, title loan, or personal loan* (2017-23) and *Payday loan, title loan, personal loan, or advance loan* (2023+). |
| Excluded | Payday loans, title loans, pawn loans, earned-wage access, other advances of future income, tax refund anticipation loans, and records with no sub-product under the combined payday/personal product (see `config/scope_option6.json`). |
| Full history | 2011-12-01 to the latest complaint date (2026-11-27 in the delivered run). |
| Comparison period | 2018-01-01 to the latest complaint date. The current CFPB issue taxonomy applies to both products for the whole period, which makes issue shares comparable. Trends use the full history. |
| Partial period | The latest month and year are partial and labelled with `*` or a dotted line. The most recent ~2 weeks are also incomplete because the CFPB publishes a complaint after the company responds or after 15 days. |

## Common measures

| Measure | Definition |
|---|---|
| Total complaints | Count of distinct curated Complaint IDs in scope and period. `_id` equals Complaint ID and is unique, so a document count is a distinct count. |
| Complaint trend | Count by `year_month` or `year`. Year-over-year change is reported only between complete years, or between the same complete months (Jan–Oct 2025 vs Jan–Oct 2026). |
| Issue share | Complaints with the issue (or issue family) ÷ all complaints in the same loan group, ×100. Raw counts are always shown alongside. |
| Sub-issue breakdown | Count by `sub_issue` within one issue. "(no sub-issue defined)" means the CFPB defines no sub-issues for that product/issue pair; it is not missing data. |
| Company response distribution | Count and within-group share of each `company_response` value as published. |
| Relief rate | (Closed with monetary relief + Closed with non-monetary relief) ÷ complaints. The headline version divides by **closed** complaints, which excludes *In progress*. |
| Timely response % | Valid "Yes" ÷ (valid "Yes" + valid "No"), ×100. Missing or invalid values are counted and reported separately (0 in this dataset). |
| Receipt-to-referral interval | `date_sent_to_company − date_received` in days. Reported only where `interval_status = valid`. Negative intervals and missing dates are counted, not averaged. This is CFPB handling time, **not** company resolution time. |
| Geography | Distribution by `state` (default level). "(missing)" is shown explicitly. There is no per-capita adjustment, so large states rank high partly because of population. |
| Channel | Distribution by `submitted_via`. |
| Completeness | Present ÷ total per field. Optional fields (ZIP, tags, public response, sub-issue) are flagged as optional. |
| Freshness | Latest `date_received` in the serving layer, the last successful API run and the serving refresh time (`pipeline_state`). |

## Analytical questions

1. **AQ1 (pre-declared for the demo).** How does the issue profile differ between vehicle loans and personal loans?
2. **AQ2 (pre-declared for the demo).** How do company responses differ between the two products: relief, explanation-only, and timeliness?
3. **AQ3.** How have complaint volumes changed for each product over time, and how do taxonomy changes and partial periods affect that reading?
4. **AQ4 (diagnostic).** Within each product, which issue families are most often closed with relief?
5. **AQ5.** How concentrated are complaints among companies and states, and do submission channels differ between the products?
