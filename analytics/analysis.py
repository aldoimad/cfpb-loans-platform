"""Reproducible analysis for Option 6 (vehicle loans vs personal loans).

Reads ONLY from the MongoDB serving layer, through the same named queries the
dashboard uses (database/queries.py), and writes:
  analytics/outputs/*.csv        one table per chart / finding
  analytics/outputs/fig*.png     charts used in the report and slides
  analytics/outputs/findings.json headline numbers quoted in the report

Usage: python -m analytics.analysis
Metric definitions: analytics/METRICS.md
"""
from __future__ import annotations

import json
import textwrap
from datetime import date
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from database import queries as Q  # noqa: E402
from ingestion.common import mongo_db  # noqa: E402

OUT = Path(__file__).resolve().parent / "outputs"
COLORS = {"Vehicle loan": "#257de0", "Personal loan": "#f47230"}
GROUPS = ["Vehicle loan", "Personal loan"]
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
COMPARE_START = date(2018, 1, 1)   # current CFPB taxonomy in force for both products all year


def style(ax, title, subtitle=None, xlabel=None, ylabel=None):
    if subtitle:
        subtitle = "\n".join(textwrap.wrap(subtitle, 88))
    nlines = subtitle.count("\n") + 1 if subtitle else 0
    ax.set_title(title, loc="left", fontsize=12, color=INK, fontweight="bold", pad=8 + 13 * nlines)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, fontsize=8.5, color=INK2, va="bottom")
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    ax.tick_params(colors=INK2, labelsize=8.5)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    if xlabel:
        ax.set_xlabel(xlabel, color=INK2, fontsize=9)
    if ylabel:
        ax.set_ylabel(ylabel, color=INK2, fontsize=9)


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=200, facecolor="white")
    plt.close(fig)


def grouped_hbar(df, cat, val, title, subtitle, xlabel, name, order=None, fmt="{:.1f}%", width=8.5, height=None):
    cats = order or list(df.groupby(cat)[val].max().sort_values().index)
    height = height or 0.5 * len(cats) + 1.7
    fig, ax = plt.subplots(figsize=(width, height))
    bh = 0.38
    for i, g in enumerate(GROUPS):
        sub = df[df.loan_group == g].set_index(cat).reindex(cats)
        ys = [k + (0.2 if i == 0 else -0.2) for k in range(len(cats))]
        ax.barh(ys, sub[val].fillna(0), height=bh - 0.04, color=COLORS[g], label=g)
        for y, v in zip(ys, sub[val]):
            label = "not a CFPB category for this product" if pd.isna(v) else fmt.format(v)
            ax.text((0 if pd.isna(v) else v) + 0.3, y, label, va="center", fontsize=7.5, color=INK2,
                    style="italic" if pd.isna(v) else "normal")
    ax.set_yticks(range(len(cats)))
    ax.set_yticklabels(cats)
    style(ax, title, subtitle, xlabel=xlabel)
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.legend(frameon=False, fontsize=8.5, loc="lower right")
    save(fig, name)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    db = mongo_db()
    refresh = db.pipeline_state.find_one({"_id": "serving_refresh"}) or {}
    latest = date.fromisoformat(refresh.get("latest_date_received", "2026-11-29"))
    ALL = Q.Filters()
    CMP = Q.Filters(start=COMPARE_START, end=latest)
    findings: dict = {"latest_date_received": latest.isoformat(), "comparison_period":
                      f"{COMPARE_START.isoformat()} to {latest.isoformat()}",
                      "serving_refresh": str(refresh.get("at")), "source_curation_run": refresh.get("source_curation_run")}

    # ---- headline -------------------------------------------------------------
    h_all = pd.DataFrame(Q.headline(db, ALL)).rename(columns={"_id": "loan_group"})
    h_cmp = pd.DataFrame(Q.headline(db, CMP)).rename(columns={"_id": "loan_group"})
    h_all.to_csv(OUT / "headline_all_years.csv", index=False)
    h_cmp.to_csv(OUT / "headline_comparison_period.csv", index=False)
    findings["total_curated"] = int(h_all.complaints.sum())
    findings["by_group_all_years"] = dict(zip(h_all.loan_group, h_all.complaints.astype(int)))
    findings["by_group_comparison_period"] = dict(zip(h_cmp.loan_group, h_cmp.complaints.astype(int)))
    findings["timely_pct_comparison_period"] = dict(zip(h_cmp.loan_group, h_cmp.timely_pct.round(2)))

    # ---- AQ3 trends -------------------------------------------------------------
    yr = pd.DataFrame(Q.yearly_trend(db, ALL)).pivot(index="year", columns="loan_group", values="complaints")[GROUPS]
    yr.to_csv(OUT / "yearly_counts.csv")
    mo = pd.DataFrame(Q.monthly_trend(db, ALL)).pivot(index="year_month", columns="loan_group",
                                                       values="complaints")[GROUPS].fillna(0)
    mo.to_csv(OUT / "monthly_counts.csv")
    # like-for-like YTD comparison: complete months Jan-Oct
    ytd = {g: {"2025_jan_oct": int(mo.loc["2025-01":"2025-10", g].sum()),
               "2026_jan_oct": int(mo.loc["2026-01":"2026-10", g].sum())} for g in GROUPS}
    for g in GROUPS:
        ytd[g]["change_pct"] = round(100 * (ytd[g]["2026_jan_oct"] / ytd[g]["2025_jan_oct"] - 1), 1)
        findings.setdefault("yoy", {})[g] = {
            "2018": int(yr.loc[2018, g]), "2024": int(yr.loc[2024, g]), "2025": int(yr.loc[2025, g]),
            "2025_vs_2024_pct": round(100 * (yr.loc[2025, g] / yr.loc[2024, g] - 1), 1),
            "2025_vs_2018_multiple": round(yr.loc[2025, g] / yr.loc[2018, g], 2)}
    findings["ytd_jan_oct"] = ytd

    fig, ax = plt.subplots(figsize=(8.5, 4.2))
    full = yr.loc[:2025]
    for g in GROUPS:
        ax.plot(full.index, full[g], color=COLORS[g], linewidth=2, marker="o", markersize=4, label=g)
        ax.plot([2025, 2026], [yr.loc[2025, g], yr.loc[2026, g]], color=COLORS[g], linewidth=2, linestyle=":",
                marker="o", markersize=4, markerfacecolor="white")
        ax.text(2026.15, yr.loc[2026, g], f"{int(yr.loc[2026, g]):,}", fontsize=8, color=INK2, va="center")
    ax.set_xticks(list(yr.index))
    ax.set_xticklabels([str(y) if y < 2026 else "2026*" for y in yr.index], rotation=0)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
    style(ax, "Published complaints per year", f"*2026 partial: data to {latest:%d %b %Y}. Counts, not rates. "
          "Source: CFPB Consumer Complaint Database.", ylabel="Complaints")
    ax.legend(frameon=False, fontsize=9, loc="upper left")
    save(fig, "fig1_yearly_trend.png")

    fig, ax = plt.subplots(figsize=(8.5, 4.0))
    m = mo.loc["2020-01":]
    idx = pd.to_datetime(m.index + "-01")
    for g in GROUPS:
        ax.plot(idx[:-1], m[g].iloc[:-1], color=COLORS[g], linewidth=1.8, label=g)
        ax.plot(idx[-2:], m[g].iloc[-2:], color=COLORS[g], linewidth=1.8, linestyle=":")
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
    style(ax, "Monthly complaints since January 2020",
          f"Last month ({m.index[-1]}) is partial; recent weeks also understate volume because complaints are "
          "published after the company responds or 15 days.", ylabel="Complaints per month")
    ax.legend(frameon=False, fontsize=9, loc="upper left")
    save(fig, "fig2_monthly_trend.png")

    # ---- AQ1 issue profile --------------------------------------------------------
    fam = pd.DataFrame(Q.issue_mix(db, CMP, "issue_family"))
    fam.to_csv(OUT / "issue_family_share_2018_2026.csv", index=False)
    iss = pd.DataFrame(Q.issue_mix(db, CMP, "issue"))
    iss.to_csv(OUT / "issue_share_2018_2026.csv", index=False)
    findings["issue_family_share"] = {g: dict(zip(fam[fam.loan_group == g].issue_family,
                                                  fam[fam.loan_group == g].share_pct.round(1))) for g in GROUPS}
    findings["issue_family_count"] = {g: dict(zip(fam[fam.loan_group == g].issue_family,
                                                  fam[fam.loan_group == g].complaints.astype(int))) for g in GROUPS}
    findings["top_issues"] = {g: iss[iss.loan_group == g].head(5)[["issue", "complaints", "share_pct"]]
                              .round(1).to_dict("records") for g in GROUPS}
    order = list(fam.groupby("issue_family").share_pct.max().sort_values().index)
    grouped_hbar(fam, "issue_family", "share_pct", "Issue profile: share of each product's complaints",
                 f"Harmonised issue families, {COMPARE_START:%b %Y}–{latest:%b %Y}. Shares within each loan group "
                 f"(vehicle n={findings['by_group_comparison_period']['Vehicle loan']:,}; personal "
                 f"n={findings['by_group_comparison_period']['Personal loan']:,}).",
                 "% of the loan group's complaints", "fig3_issue_family_share.png", order=order)
    # sub-issues for the largest shared family
    subs = []
    for issue in ["Managing the loan or lease", "Charged fees or interest you didn't expect", "Repossession",
                  "Problems at the end of the loan or lease", "Problem when making payments"]:
        subs += [{**r, "issue": issue} for r in Q.sub_issue_breakdown(db, CMP, issue)]
    pd.DataFrame(subs).to_csv(OUT / "sub_issue_breakdown_selected.csv", index=False)

    # ---- AQ2 company response -------------------------------------------------------
    resp = pd.DataFrame(Q.response_distribution(db, CMP))
    resp.to_csv(OUT / "response_distribution_2018_2026.csv", index=False)
    findings["response_share"] = {g: dict(zip(resp[resp.loan_group == g].company_response,
                                              resp[resp.loan_group == g].share_pct.round(2))) for g in GROUPS}
    findings["response_count"] = {g: dict(zip(resp[resp.loan_group == g].company_response,
                                              resp[resp.loan_group == g].complaints.astype(int))) for g in GROUPS}
    # relief rate among closed complaints (excludes In progress)
    relief = {}
    for g in GROUPS:
        r = findings["response_count"][g]
        closed = sum(v for k, v in r.items() if k != "In progress")
        rel = r.get("Closed with monetary relief", 0) + r.get("Closed with non-monetary relief", 0)
        relief[g] = {"closed": closed, "any_relief": rel, "relief_pct_of_closed": round(100 * rel / closed, 2),
                     "monetary_pct_of_closed": round(100 * r.get("Closed with monetary relief", 0) / closed, 2)}
    findings["relief_rate"] = relief
    order = ["Closed with explanation", "Closed with non-monetary relief", "Closed with monetary relief",
             "In progress", "Untimely response"]
    grouped_hbar(resp[resp.company_response.isin(order)], "company_response", "share_pct",
                 "Company response to consumer", f"{COMPARE_START:%b %Y}–{latest:%b %Y}; share of each loan group's "
                 "complaints. 'In progress' = company has not yet closed the complaint.",
                 "% of the loan group's complaints", "fig4_response_share.png", order=order[::-1], fmt="{:.1f}%")

    tby = pd.DataFrame(Q.timely_by_year(db, ALL))
    tby.to_csv(OUT / "timely_by_year.csv", index=False)
    fig, ax = plt.subplots(figsize=(8.5, 3.8))
    for g in GROUPS:
        s = tby[tby.loan_group == g]
        ax.plot(s.year, s.timely_pct, color=COLORS[g], linewidth=2, marker="o", markersize=4, label=g)
    ax.set_ylim(88, 100.5)
    ax.set_xticks(sorted(tby.year.unique()))
    ax.set_xticklabels([str(y) if y < 2026 else "2026*" for y in sorted(tby.year.unique())], fontsize=8)
    style(ax, "Timely response rate by year", "Valid 'Yes' ÷ (valid 'Yes' + valid 'No'). 0 missing/invalid values. "
          "Axis starts at 88%. *2026 partial.", ylabel="% timely")
    ax.legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "fig5_timely_by_year.png")
    findings["timely_by_year"] = {g: dict(zip(tby[tby.loan_group == g].year.astype(int),
                                              tby[tby.loan_group == g].timely_pct.round(2))) for g in GROUPS}
    findings["timely_no_count_cmp"] = {g: int(tby[(tby.loan_group == g) & (tby.year >= 2018)].no.sum()) for g in GROUPS}

    # ---- AQ4 relief by issue family (diagnostic) ------------------------------------
    rif = pd.DataFrame(Q.relief_by_issue_family(db, CMP))
    rif.to_csv(OUT / "relief_by_issue_family.csv", index=False)
    findings["relief_by_issue_family"] = {g: rif[rif.loan_group == g][["issue_family", "complaints", "relief_pct"]]
                                          .round(1).to_dict("records") for g in GROUPS}
    order = list(rif.groupby("issue_family").complaints.sum().sort_values().index)
    grouped_hbar(rif, "issue_family", "relief_pct", "Share closed with relief, by issue family",
                 "Monetary + non-monetary relief ÷ all complaints in the cell, 2018–2026. Not a measure of "
                 "service quality.", "% closed with relief", "fig6_relief_by_issue_family.png", order=order)

    # ---- AQ5 concentration, geography, channel ---------------------------------------
    comp = pd.DataFrame(Q.top_companies(db, CMP, 10))
    comp.to_csv(OUT / "top_companies.csv", index=False)
    findings["top10_company_share"] = {g: round(comp[comp.loan_group == g].share_of_group_pct.sum(), 1) for g in GROUPS}
    findings["top_companies"] = {g: comp[comp.loan_group == g].head(5)[["company", "complaints", "share_of_group_pct"]]
                                 .round(1).to_dict("records") for g in GROUPS}
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))
    for ax, g in zip(axes, GROUPS):
        s = comp[comp.loan_group == g].iloc[::-1]
        ax.barh(s.company.str.slice(0, 34), s.share_of_group_pct, color=COLORS[g], height=0.62)
        for y, v, n in zip(range(len(s)), s.share_of_group_pct, s.complaints):
            ax.text(v + 0.2, y, f"{v:.1f}%  ({n:,})", va="center", fontsize=7.5, color=INK2)
        style(ax, g, None, xlabel="% of the group's complaints")
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color=GRID)
        ax.tick_params(axis="y", labelsize=7.5)
        ax.set_xlim(0, s.share_of_group_pct.max() * 1.45)
    fig.suptitle("Ten companies with the most complaints, 2018–2026 (counts reflect size and product mix, "
                 "not quality)", x=0.01, ha="left", fontsize=11, fontweight="bold", color=INK)
    save(fig, "fig7_top_companies.png")

    st = pd.DataFrame(Q.distribution(db, CMP, "state"))
    st.to_csv(OUT / "state_distribution.csv", index=False)
    top_states = list(st.groupby("state").complaints.sum().sort_values(ascending=False).head(10).index)
    grouped_hbar(st[st.state.isin(top_states)], "state", "share_pct", "Ten states with the most complaints",
                 "Share of each loan group's complaints, 2018–2026. Reflects population; no per-capita "
                 "adjustment applied.", "% of the loan group's complaints", "fig8_states.png",
                 order=top_states[::-1], height=5.6)
    findings["state_missing"] = {g: int(st[(st.loan_group == g) & (st.state == "(missing)")].complaints.sum())
                                 for g in GROUPS}
    findings["top_states"] = {g: st[st.loan_group == g].head(5)[["state", "share_pct"]].round(1).to_dict("records")
                              for g in GROUPS}
    ch = pd.DataFrame(Q.distribution(db, CMP, "submitted_via"))
    ch.to_csv(OUT / "channel_distribution.csv", index=False)
    findings["channel_share"] = {g: dict(zip(ch[ch.loan_group == g].submitted_via,
                                             ch[ch.loan_group == g].share_pct.round(1))) for g in GROUPS}

    # ---- receipt-to-referral interval ------------------------------------------------
    iv = pd.DataFrame(Q.interval_stats(db, CMP))
    iv.to_csv(OUT / "interval_stats_2018_2026.csv", index=False)
    iv_all = pd.DataFrame(Q.interval_stats(db, ALL))
    iv_all.to_csv(OUT / "interval_stats_all_years.csv", index=False)
    findings["interval"] = iv.round(2).to_dict("records")
    findings["interval_all_years"] = iv_all.round(2).to_dict("records")

    (OUT / "findings.json").write_text(json.dumps(findings, indent=2, default=str), encoding="utf-8")
    print(json.dumps(findings, indent=1, default=str)[:4000])


if __name__ == "__main__":
    main()
