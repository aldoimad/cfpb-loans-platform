"""Streamlit dashboard - Option 6: vehicle loans vs personal loans.

Run: streamlit run dashboard/app.py
Audience: a policy analyst or operations manager. Shows aggregates only."""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

from dashboard import data as D  # noqa: E402
from database import queries as Q  # noqa: E402

st.set_page_config(page_title="Vehicle vs personal loan complaints", layout="wide")

LIMITATIONS = """
**What these figures can and cannot tell you**
- They count **published CFPB complaints**, not customers, loans or experiences. A company or state with more
  complaints may simply have more customers; no per-customer or per-capita rate is shown.
- Complaints are published after the company responds or after 15 days, so the **latest weeks are incomplete**
  and the last month is partial.
- CFPB product and issue labels changed in 2017 and 2023. Issue *families* are this project's harmonisation;
  the original labels are kept and shown at issue level.
- *Timely response* records whether the company answered within the CFPB's time frame; it is not a measure of
  satisfaction or resolution. The *receipt-to-referral interval* is CFPB handling time, not the company's
  resolution time.
- Payday, title, pawn and advance loans are **excluded** from both groups (see the scope note).
"""


def plot_layout(fig, height=380, ytitle=None, xtitle=None):
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=30, b=10), legend_title_text="",
                      plot_bgcolor="white", font=dict(size=12),
                      legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0))
    fig.update_xaxes(showgrid=False, title=xtitle)
    fig.update_yaxes(gridcolor="#e6e6e6", title=ytitle)
    return fig


def empty_notice(frame: pd.DataFrame) -> bool:
    if frame is None or frame.empty:
        st.info("No complaints match the current filters. Widen the date range or clear a filter.")
        return True
    return False


# ------------------------------------------------------------------ connection
try:
    db = D.connect()
except D.DatabaseUnavailable as exc:
    st.title("Vehicle loans vs personal loans: CFPB complaints")
    st.error("The serving database is unavailable, so no figures can be shown. "
             "Check that MongoDB is running and MONGO_URI is correct, then reload the page.")
    with st.expander("Technical detail"):
        st.code(str(exc)[:500])
    st.stop()

fresh = D.freshness(db)
lo, hi = D.date_bounds(db)
opts = D.options(db)

# ------------------------------------------------------------------ sidebar filters
st.sidebar.header("Filters")
default_start = max(lo, date(2018, 1, 1))
dr = st.sidebar.date_input("Date received (from, to)", value=(default_start, hi), min_value=lo, max_value=hi,
                           key="date_range")
if isinstance(dr, (tuple, list)) and len(dr) == 2:
    start, end = dr
else:
    start, end = (dr[0] if isinstance(dr, (tuple, list)) and dr else default_start), hi
groups = st.sidebar.multiselect("Loan product", D.GROUPS, default=D.GROUPS, key="groups")
types = st.sidebar.multiselect("Sub-product (loan type)", opts["loan_type"], key="types")
fams = st.sidebar.multiselect("Issue family", opts["issue_family"], key="fams")
states = st.sidebar.multiselect("State", ["(missing)"] + opts["state"], key="states")
channels = st.sidebar.multiselect("Submission channel", opts["submitted_via"], key="channels")
companies = st.sidebar.multiselect("Company", opts["company"], key="companies")
st.sidebar.caption("Empty filter = all values. '(missing)' selects complaints with no state.")

st.title("Vehicle loans vs personal loans: CFPB complaints")
st.markdown(f"**Scope - project option 6:** vehicle loans and leases vs personal installment loans and lines of "
            f"credit, payday/title/pawn/advance loans excluded. **Reporting period:** {start:%d %b %Y} to "
            f"{end:%d %b %Y}.")
q_icon = {"pass": "✅ quality checks passed", "warn": "⚠️ quality warnings", "fail": "⛔ quality gate failed"}
st.caption(f"Data to **{fresh['latest_date_received']}** · serving layer refreshed "
           f"**{str(fresh['serving_refreshed_at'])[:16]} UTC** · {q_icon.get(fresh['quality_status'], 'quality unknown')}"
           f" · last API collection {str(fresh['last_api_run_at'])[:16]} UTC")
with st.expander("Limitations - read before interpreting", expanded=False):
    st.markdown(LIMITATIONS)

problems = D.validate_filters(start, end, groups)
if problems:
    for p in problems:
        st.warning(p)
    st.stop()

F = Q.Filters(start=start, end=end, loan_groups=groups, loan_types=types, states=states, channels=channels,
              issue_families=fams, companies=companies)

head = D.df(Q.headline(db, F))
if empty_notice(head):
    st.stop()
head = head.rename(columns={"_id": "loan_group"}).set_index("loan_group")
head = head.reindex([g for g in D.GROUPS if g in head.index])

tabs = st.tabs(["Overview & trends", "Issues", "Company responses", "Geography & companies", "Data quality"])

# ------------------------------------------------------------------ 1 overview
with tabs[0]:
    cols = st.columns(len(head) * 2)
    for i, (g, r) in enumerate(head.iterrows()):
        cols[2 * i].metric(f"{g}: complaints", f"{int(r.complaints):,}")
        cols[2 * i + 1].metric(f"{g}: timely response", "n/a" if pd.isna(r.timely_pct) else f"{r.timely_pct:.1f}%",
                               help="Valid Yes / (valid Yes + valid No)")
    gran = st.radio("Granularity", ["Month", "Year"], horizontal=True, key="gran")
    if gran == "Month":
        tr = D.df(Q.monthly_trend(db, F))
        if not empty_notice(tr):
            fig = px.line(tr, x="year_month", y="complaints", color="loan_group", color_discrete_map=D.COLORS, category_orders={"loan_group": D.GROUPS})
            st.plotly_chart(plot_layout(fig, ytitle="Complaints per month", xtitle="Month received"),
                            use_container_width=True)
            st.caption(f"The last month shown ({tr.year_month.max()}) may be partial; recent weeks are incomplete "
                       "until complaints are published.")
    else:
        tr = D.df(Q.yearly_trend(db, F))
        if not empty_notice(tr):
            fig = px.bar(tr, x="year", y="complaints", color="loan_group", barmode="group",
                         color_discrete_map=D.COLORS, category_orders={"loan_group": D.GROUPS})
            st.plotly_chart(plot_layout(fig, ytitle="Complaints per year", xtitle="Year received"),
                            use_container_width=True)
            st.caption(f"{end.year} is partial if the period ends before 31 Dec.")

# ------------------------------------------------------------------ 2 issues
with tabs[1]:
    level = st.radio("Level", ["Issue family (harmonised)", "CFPB issue (original label)"], horizontal=True,
                     key="level")
    lv = "issue_family" if level.startswith("Issue family") else "issue"
    im = D.df(Q.issue_mix(db, F, lv))
    if not empty_notice(im):
        top = im.groupby(lv).complaints.sum().sort_values(ascending=False).head(12).index
        sub = im[im[lv].isin(top)]
        fig = px.bar(sub, y=lv, x="share_pct", color="loan_group", barmode="group", orientation="h",
                     color_discrete_map=D.COLORS, hover_data={"complaints": ":,", "group_total": ":,",
                                                              "share_pct": ":.1f"},
                     category_orders={lv: list(top), "loan_group": D.GROUPS})
        st.plotly_chart(plot_layout(fig, height=480, xtitle="% of the loan product's complaints"),
                        use_container_width=True)
        st.caption("Shares are within each loan product, so the two products can be compared despite different "
                   "volumes. Hover for counts.")
        with st.expander("Counts and shares table"):
            st.dataframe(im.rename(columns={"share_pct": "share %"}).round(1), hide_index=True)
        issues = sorted(D.df(Q.issue_mix(db, F, "issue"))["issue"].dropna().unique())
        pick = st.selectbox("Sub-issues for issue", issues, key="sub_issue_pick") if issues else None
        if pick:
            sb = D.df(Q.sub_issue_breakdown(db, F, pick))
            if not empty_notice(sb):
                st.dataframe(sb, hide_index=True)
                st.caption("'(no sub-issue defined)' means the CFPB does not define sub-issues for this issue "
                           "in that period; it is not missing data.")

# ------------------------------------------------------------------ 3 responses
with tabs[2]:
    rd = D.df(Q.response_distribution(db, F))
    if not empty_notice(rd):
        fig = px.bar(rd, y="company_response", x="share_pct", color="loan_group", barmode="group", orientation="h",
                     color_discrete_map=D.COLORS, category_orders={"loan_group": D.GROUPS}, hover_data={"complaints": ":,", "share_pct": ":.2f"})
        st.plotly_chart(plot_layout(fig, height=380, xtitle="% of the loan product's complaints"),
                        use_container_width=True)
        tb = D.df(Q.timely_by_year(db, F))
        c1, c2 = st.columns(2)
        with c1:
            fig = px.line(tb, x="year", y="timely_pct", color="loan_group", markers=True,
                          color_discrete_map=D.COLORS, category_orders={"loan_group": D.GROUPS})
            st.plotly_chart(plot_layout(fig, height=320, ytitle="% timely (valid Yes/No only)"),
                            use_container_width=True)
            miss = int(tb.missing_or_invalid.sum())
            st.caption(f"Missing or invalid timely values in selection: {miss:,} (excluded from the percentage).")
        with c2:
            iv = D.df(Q.interval_stats(db, F))
            if not iv.empty:
                show = iv[["loan_group", "valid", "median_days", "p90_days", "same_day_pct", "negative", "missing"]]
                st.markdown("**Receipt-to-referral interval (days from CFPB receipt to sending to company)**")
                st.dataframe(show.round(1).rename(columns={"same_day_pct": "same day %"}), hide_index=True)
                st.caption("Negative intervals (sent before received) and missing dates are counted, not used.")

# ------------------------------------------------------------------ 4 geography & companies
with tabs[3]:
    c1, c2 = st.columns(2)
    with c1:
        stt = D.df(Q.distribution(db, F, "state"))
        if not empty_notice(stt):
            top = stt.groupby("state").complaints.sum().sort_values(ascending=False).head(15).index
            fig = px.bar(stt[stt.state.isin(top)], x="state", y="share_pct", color="loan_group", barmode="group",
                         color_discrete_map=D.COLORS, category_orders={"state": list(top), "loan_group": D.GROUPS},
                         hover_data={"complaints": ":,"})
            st.plotly_chart(plot_layout(fig, height=360, ytitle="% of the loan product's complaints"),
                            use_container_width=True)
            st.caption("Top 15 states by complaints. Large states rank high because of population; no per-capita "
                       f"adjustment. Complaints with no state: {int(stt[stt.state == '(missing)'].complaints.sum()):,}.")
    with c2:
        ch = D.df(Q.distribution(db, F, "submitted_via"))
        if not empty_notice(ch):
            fig = px.bar(ch, x="submitted_via", y="share_pct", color="loan_group", barmode="group",
                         color_discrete_map=D.COLORS, category_orders={"loan_group": D.GROUPS}, hover_data={"complaints": ":,"})
            st.plotly_chart(plot_layout(fig, height=360, ytitle="% of the loan product's complaints",
                                        xtitle="Submitted via"), use_container_width=True)
    tc = D.df(Q.top_companies(db, F, 10))
    if not empty_notice(tc):
        st.markdown("**Companies with the most complaints** (counts reflect company size and product mix; "
                    "this is not a quality ranking)")
        st.dataframe(tc.round(1).rename(columns={"share_of_group_pct": "share of product %", "relief_pct": "relief %",
                                                 "timely_pct": "timely %"}), hide_index=True)

# ------------------------------------------------------------------ 5 quality
with tabs[4]:
    rep = D.latest_quality_report(db)
    c1, c2, c3 = st.columns(3)
    c1.metric("Complaints in serving layer", f"{fresh['complaints_loaded']:,}" if fresh["complaints_loaded"] else "-")
    c2.metric("Latest complaint date", str(fresh["latest_date_received"]))
    c3.metric("API high-water mark", str(fresh["high_water_mark"]))
    if rep:
        rec = rep.get("reconciliation", {})
        st.markdown(f"**Latest curation run** `{rep['_id']}` ({rep.get('mode')}) - status **{rep.get('status')}**")
        st.markdown(f"Reconciliation: `{rec.get('equation')}` -> difference **{rec.get('difference')}**")
        recon = pd.DataFrame([{"stage": k, "records": v} for k, v in rec.items()
                              if isinstance(v, int) and k not in ("lhs", "rhs", "difference")])
        st.dataframe(recon, hide_index=True)
        checks = pd.DataFrame([{"check": k, **v} for k, v in rep.get("quality_gate", {}).get("checks", {}).items()])
        st.markdown("**Quality checks (thresholds fixed before analysis)**")
        st.dataframe(checks, hide_index=True)
        comp = pd.DataFrame([{"field": k, **{kk: vv for kk, vv in v.items()}} for k, v in
                             rep.get("completeness", {}).items()])
        st.markdown("**Field completeness** (sub-issue: 'not applicable' where the CFPB defines none)")
        st.dataframe(comp, hide_index=True)
    else:
        st.info("No successful curation report found.")
