"""Draws docs/architecture.png (run: python docs/make_architecture_diagram.py)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

INK, INK2 = "#191919", "#555555"
fig, ax = plt.subplots(figsize=(13, 6.2))
ax.set_xlim(0, 130); ax.set_ylim(0, 62); ax.axis("off")

def box(x, y, w, h, title, lines, color):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2", fc=color, ec="#9aa5b1", lw=1))
    ax.text(x + w / 2, y + h - 2.6, title, ha="center", va="top", fontsize=10.5, fontweight="bold", color=INK)
    ax.text(x + w / 2, y + h - 6.8, "\n".join(lines), ha="center", va="top", fontsize=8, color=INK2, linespacing=1.45)

def arrow(x1, y1, x2, y2, label=None):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="-|>", color="#4a5560", lw=1.3))
    if label:
        dx = 1.2 if x1 == x2 else 0
        ax.text((x1 + x2) / 2 + dx, (y1 + y2) / 2 + (0 if dx else 1.2), label, ha="left" if dx else "center", fontsize=7.5, color=INK2)

SRC, ING, RAW, PROC, SERV, VIS = "#f3f4f6", "#e8f1fc", "#fdf0e8", "#e9f7f2", "#f1edfc", "#fdf6e3"
box(1, 36, 19, 22, "CFPB sources", ["Full CSV ZIP", "(official archive)", "", "Complaint API", "(JSON, paged)"], SRC)
box(25, 36, 21, 22, "Collection (Python)", ["historical_load.py", "api_collector.py", "bounded 1-day slices,", "retries, run log,", "high-water mark", "+30-day overlap"], ING)
box(51, 36, 23, 22, "Raw layer (MinIO)", ["raw/cfpb/full_load/", "  ingest_date=D/ zip+csv", "raw/cfpb/api/ingest_date=D/", "  run_id=R/response_*.json", "manifests + SHA-256", "write-once"], RAW)
box(79, 36, 24, 22, "Processing (PySpark)", ["explicit schema, standardise", "scope rules (option 6)", "validate -> quarantine", "dedup by Complaint ID", "derive, aggregate", "quality gate + reconciliation"], PROC)
box(79, 4, 24, 24, "Curated layer (MinIO)", ["curated/complaints/option=6/", "  year=YYYY/month=MM/", "curated/aggregates/", "quality/run_id=R/", "  quality_report.json", "quarantine/run_id=R/"], RAW)
box(51, 4, 23, 24, "Serving (MongoDB Atlas)", ["complaints (_id = Complaint ID)", "  unique + 7 query indexes", "agg_monthly / issue / response", "  / state / channel / company", "ingestion_runs, processing_runs", "pipeline_state (HWM)"], SERV)
box(25, 4, 21, 24, "Visualisation", ["Streamlit dashboard", "5 views, 7 filters", "freshness + quality", "limitations note", "", "analysis.py -> report"], VIS)
box(107, 20, 22, 38, "Operations", ["Docker Compose", "(minio, mongo*, pipeline,", " dashboard)", "", "scheduler: every 12 h", "collect -> curate -> load", "", "pytest: 58 tests", "config/.env (secrets", " outside Git)", "", "*local Mongo optional;", " Atlas preferred"], "#f6f6f6")
arrow(20, 47, 25, 47); arrow(46, 47, 51, 47, "store first")
arrow(74, 47, 79, 47, "stage")
arrow(91, 36, 91, 28, "write")
arrow(79, 16, 74, 16, "upsert")
arrow(51, 16, 46, 16, "queries")
ax.text(1, 61, "Public Banking Complaints Data Platform - Option 6: vehicle loans vs personal loans", fontsize=12.5,
        fontweight="bold", color=INK)
fig.tight_layout(); fig.savefig("docs/architecture.png", dpi=200, facecolor="white")
