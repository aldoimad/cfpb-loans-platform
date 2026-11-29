// Demo deck: Option 6 - Vehicle loans vs personal loans (CFPB complaints platform)
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("/root/.claude/skills/synced/ad2967a1-b51f-49a1-8b71-81bdf6685474_0ff1ba10-59d5-4f2b-ba6a-b119a2dceac4/pptx/scripts/apply_theme.js");

const REPO = "/home/claude/cfpb-loans-platform";
const THEME = {
  name: "CFPB Loans",
  headFontFace: "Cambria",
  bodyFontFace: "Calibri",
  colors: {
    dk1: "1B2333", lt1: "FFFFFF", dk2: "14213D", lt2: "F1F4F8",
    accent1: "257DE0", accent2: "F47230", accent3: "0E9F7E", accent4: "6B7280",
    accent5: "D6E6FA", accent6: "FDE3D5", hlink: "257DE0", folHlink: "6A4CE2",
  },
};
const HEX = { veh: "257DE0", per: "F47230", grid: "E3E7ED", muted: "6B7280", ink: "1B2333", navy: "14213D", teal: "0E9F7E" };

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13.33 x 7.5
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Vehicle loans vs personal loans - CFPB complaints data platform";
pres.author = "020IABDM2 project team";
const C = pres.SchemeColor;

// ---------------------------------------------------------------- layouts
pres.defineSlideMaster({
  title: "TITLE_DARK",
  background: { color: C.text2 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.8, y: 2.2, w: 11.7, h: 1.6, fontSize: 40, bold: true, color: C.background1, valign: "bottom", align: "left", fontFace: THEME.headFontFace }, text: "" } },
    { placeholder: { options: { name: "sub", type: "body", x: 0.8, y: 3.95, w: 11.7, h: 1.2, fontSize: 18, color: C.accent5, valign: "top" }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "CONTENT",
  background: { color: C.background1 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.35, w: 12.1, h: 0.85, fontSize: 26, bold: true, color: C.text2, valign: "middle", align: "left", fontFace: THEME.headFontFace }, text: "" } },
    { text: { text: "020IABDM2 Big Data Frameworks · Option 6", options: { x: 0.6, y: 7.0, w: 6, h: 0.3, fontSize: 10, color: C.accent4 } } },
  ],
  slideNumber: { x: 12.2, y: 7.0, w: 0.6, h: 0.3, fontSize: 10, color: C.accent4, align: "right" },
});
pres.defineSlideMaster({
  title: "SECTION_DARK",
  background: { color: C.text2 },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.8, y: 2.6, w: 11.7, h: 1.2, fontSize: 36, bold: true, color: C.background1, align: "left", fontFace: THEME.headFontFace }, text: "" } },
    { placeholder: { options: { name: "sub", type: "body", x: 0.8, y: 3.8, w: 11.7, h: 0.9, fontSize: 18, color: C.accent5 }, text: "" } },
  ],
});

// ---------------------------------------------------------------- helpers
function card(slide, x, y, w, h, name, fill = C.background2) {
  slide.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: fill }, line: { type: "none" }, rectRadius: 0.08, objectName: name });
}
function stat(slide, x, y, w, big, label, color = C.text2, bigSize = 40) {
  slide.addText(big, { x, y, w, h: 0.75, fontSize: bigSize, bold: true, color, fontFace: THEME.headFontFace, margin: 0, isTextBox: true, objectName: "stat " + label });
  slide.addText(label, { x, y: y + 0.78, w, h: 0.6, fontSize: 13, color: C.text1, margin: 0, valign: "top", isTextBox: true, objectName: "stat label " + label });
}
function para(slide, text, opts) {
  slide.addText(text, { fontSize: 15, color: C.text1, valign: "top", isTextBox: true, paraSpaceAfter: 6, ...opts });
}
function bullets(items, size = 15) {
  return items.map((t, i) => {
    const runs = Array.isArray(t) ? t : [{ text: t }];
    return runs.map((r, j) => ({ text: r.text, options: { ...(r.options || {}), bullet: j === 0 ? { indent: 16 } : undefined, breakLine: j === runs.length - 1 && i < items.length - 1, fontSize: size } }));
  }).flat();
}
const chartBase = () => ({
  catAxisLabelColor: HEX.muted, valAxisLabelColor: HEX.muted, catAxisLabelFontFace: "+mn-lt", valAxisLabelFontFace: "+mn-lt",
  catAxisLabelFontSize: 11, valAxisLabelFontSize: 11, valGridLine: { color: HEX.grid, size: 0.75 }, catGridLine: { style: "none" },
  dataLabelFontFace: "+mn-lt", dataLabelFontSize: 10, dataLabelColor: HEX.ink, legendFontFace: "+mn-lt", legendFontSize: 12,
  legendColor: HEX.ink, titleFontFace: "+mn-lt", titleColor: HEX.ink, titleFontSize: 13,
});
let n = 0;
function content(title, section, notes) {
  const s = pres.addSlide({ masterName: "CONTENT", sectionTitle: section });
  s.addText(title, { placeholder: "title" });
  if (notes) s.addNotes(notes);
  n++;
  return s;
}

// ================================================================ 1 Title
pres.addSection({ title: "Introduction" });
{
  const s = pres.addSlide({ masterName: "TITLE_DARK", sectionTitle: "Introduction" });
  s.addText("Vehicle loans vs personal loans", { placeholder: "title" });
  s.addText("Public Banking Complaints Data Platform · Option 6 (payday loans excluded)\n020IABDM2 Big Data Frameworks · project demonstration", { placeholder: "sub" });
  s.addNotes("Introduce the team and the option. 15-minute demo following the brief's 8-step sequence, then 5 minutes of questions.");
}

// ================================================================ 2 Question and scope
{
  const s = content("192,869 published complaints compare two loan products", "Introduction",
    "Step 1 of the demo: the financial scope. Scope is defined by product AND sub-product across three CFPB taxonomies (2012-17, 2017-23, 2023+). Title loans excluded from both groups and reported in reconciliation.");
  card(s, 0.6, 1.45, 3.9, 2.4, "vehicle card", C.accent5);
  stat(s, 0.85, 1.65, 3.4, "129,327", "vehicle loan & lease complaints\n(2011–Nov 2026)", C.accent1, 44);
  card(s, 0.6, 4.05, 3.9, 2.4, "personal card", C.accent6);
  stat(s, 0.85, 4.25, 3.4, "63,542", "personal installment loan & line-of-credit complaints", C.accent2, 44);
  s.addText("Who it is for", { x: 5.0, y: 1.45, w: 7.7, h: 0.4, fontSize: 18, bold: true, color: C.text2, margin: 0, isTextBox: true });
  para(s, "A policy analyst at a public-interest organisation who needs to compare the two products fairly and trace every figure to source.", { x: 5.0, y: 1.9, w: 7.7, h: 0.8, margin: 0 });
  s.addText("What is in and out", { x: 5.0, y: 2.85, w: 7.7, h: 0.4, fontSize: 18, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    [{ text: "In: ", options: { bold: true } }, { text: "Vehicle loan or lease (Loan, Lease); Consumer Loan (Vehicle loan/lease, Installment, Personal line of credit); personal-loan sub-products of the payday family" }],
    [{ text: "Out: ", options: { bold: true } }, { text: "payday (19,133), title (6,031), pawn & advance (1,635), no sub-product (34)" }],
    [{ text: "Questions: ", options: { bold: true } }, { text: "AQ1 issue profile and AQ2 company response (pre-declared); AQ3 trends; AQ4 relief by issue; AQ5 companies, states, channels" }],
  ]), { x: 5.0, y: 3.3, w: 7.7, h: 3.1, color: C.text1, valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "scope bullets" });
}

// ================================================================ 3 Architecture
{
  const s = content("Seven layers, one contract between each", "Introduction",
    "Raw objects are immutable; curated is a deterministic function of raw; MongoDB holds only what the dashboard queries. MongoDB Atlas is the preferred serving store (MONGO_URI); a local mongo is an optional compose profile.");
  s.addImage({ path: REPO + "/docs/architecture.png", x: 0.9, y: 1.35, w: 11.5, h: 5.48, objectName: "architecture diagram", altText: "Architecture: CFPB sources, Python collection, MinIO raw, PySpark, MinIO curated, MongoDB, Streamlit, operations" });
}

// ================================================================ 4 Historical ingestion
pres.addSection({ title: "Platform" });
{
  const s = content("The full archive is preserved byte-for-byte with a manifest", "Platform",
    "Step 2: show the raw manifest (docs/artefacts/manifests/full_load__...). Re-running with the same file changes nothing; a different file goes to a run_id sub-path, never overwriting.");
  stat(s, 0.6, 1.5, 3.0, "19.5 M", "rows in the official CSV (19,529,608)");
  stat(s, 3.8, 1.5, 3.0, "5.9 GB", "extracted CSV + 373 MB ZIP, both kept");
  stat(s, 7.0, 1.5, 3.0, "SHA-256", "checksums of archive and extract");
  stat(s, 10.2, 1.5, 2.6, "~90 s", "full Spark curation on 2 cores");
  card(s, 0.6, 3.35, 12.1, 3.3, "manifest card");
  s.addText("raw/cfpb/full_load/ingest_date=2026-11-29/", { x: 0.9, y: 3.55, w: 11.5, h: 0.4, fontSize: 16, bold: true, fontFace: "Courier New", color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "complaints.csv.zip   373,216,604 bytes   sha256 94e84d47…ee989529",
    "complaints.csv   5,927,123,939 bytes   sha256 758c6757…6a94b81",
    "manifest.json   source URL · ingest timestamp · record count · header · date range 2011-12-01 → 2026-11-29",
    "Write-once store: identical bytes are skipped, different bytes are refused",
  ], 14), { x: 0.9, y: 4.05, w: 11.5, h: 2.4, color: C.text1, fontFace: "Courier New", valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "manifest bullets" });
}

// ================================================================ 5 Incremental
{
  const s = content("Incremental runs are bounded, retried and safe to repeat", "Platform",
    "Step 3: trigger `python -m ingestion.scheduler --once`. Show the run doc in ingestion_runs and the raw prefix. The CFPB API was unreachable from the build sandbox, so demos used dev_mock_api serving real archive records; on our machines the same collector calls the real API.");
  const steps = [
    ["Window", "high-water mark − 30-day overlap → min(today, mark + 45 d)"],
    ["Slice", "one day per request, paged at 500 (far below the 10,000 limit)"],
    ["Store first", "raw/cfpb/api/ingest_date=D/run_id=R/response_<day>_p<page>.json"],
    ["Retry", "timeouts, 429 and 5xx with back-off; max 4 retries"],
    ["Advance", "mark moves only after every slice succeeds"],
  ];
  steps.forEach(([h, t], i) => {
    const y = 1.45 + i * 1.02;
    s.addShape(pres.shapes.OVAL, { x: 0.6, y: y + 0.08, w: 0.55, h: 0.55, fill: { color: C.accent1 }, line: { type: "none" }, objectName: "step dot " + (i + 1) });
    s.addText(String(i + 1), { x: 0.6, y: y + 0.08, w: 0.55, h: 0.55, fontSize: 16, bold: true, color: C.background1, align: "center", valign: "middle", margin: 0, isTextBox: true });
    s.addText(h, { x: 1.35, y, w: 5.6, h: 0.35, fontSize: 16, bold: true, color: C.text2, margin: 0, isTextBox: true });
    s.addText(t, { x: 1.35, y: y + 0.36, w: 5.6, h: 0.5, fontSize: 13, color: C.text1, margin: 0, valign: "top", isTextBox: true });
  });
  card(s, 7.4, 1.45, 5.3, 5.1, "run evidence card");
  s.addText("Demo run (window 30 Oct – 29 Nov 2026)", { x: 7.7, y: 1.65, w: 4.8, h: 0.4, fontSize: 16, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    [{ text: "success: ", options: { bold: true } }, { text: "46 pages, 2,948 records, 2 retries after injected HTTP 503s" }],
    [{ text: "overlap: ", options: { bold: true } }, { text: "2,683 in-scope records were already curated → deduplicated, count unchanged" }],
    [{ text: "failure: ", options: { bold: true } }, { text: "API down, 2 retries → status failed, high-water mark untouched" }],
    [{ text: "logged: ", options: { bold: true } }, { text: "run ID, times, parameters, window, per-page state, retries, raw paths, counts" }],
  ], 14), { x: 7.7, y: 2.15, w: 4.8, h: 4.2, color: C.text1, valign: "top", paraSpaceAfter: 10, isTextBox: true, objectName: "run bullets" });
}

// ================================================================ 6 Reconciliation
{
  const s = content("Every one of 19.5 million rows is accounted for", "Platform",
    "Step 4: Spark transformations and count reconciliation. Equation printed by the job and stored in quality/run_id=<id>/quality_report.json. The archive contained no invalid or duplicate in-scope rows; the dev sample with 8 known-bad rows proves the checks fire.");
  const rows = [
    ["Raw rows in archive", "19,529,608"], ["Out of scope (other products)", "−19,309,906"], ["Excluded: payday", "−19,133"],
    ["Excluded: title loans", "−6,031"], ["Excluded: pawn & advances", "−1,635"], ["Excluded: no sub-product", "−34"],
    ["Rejected (quarantined)", "0"], ["Duplicates removed", "0"], ["Curated", "192,869"],
  ];
  s.addTable(rows.map((r, i) => r.map((c, j) => ({ text: c, options: { bold: i === 0 || i === rows.length - 1, align: j ? "right" : "left", color: C.text1, fill: { color: i === rows.length - 1 ? C.accent5 : (i % 2 ? C.background2 : C.background1) } } }))),
    { x: 0.6, y: 1.5, w: 6.4, colW: [4.2, 2.2], fontSize: 14, rowH: 0.48, border: { type: "none" }, objectName: "reconciliation table" });
  s.addText("Difference: 0", { x: 0.6, y: 6.0, w: 6.4, h: 0.5, fontSize: 18, bold: true, color: C.accent3, margin: 0, isTextBox: true });
  s.addText("Spark job steps", { x: 7.5, y: 1.5, w: 5.2, h: 0.4, fontSize: 18, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "Explicit schema; header drift fails the run",
    "Trim, null-tokens, Yes/No, state codes",
    "Scope rules across 3 CFPB taxonomies; labels kept",
    "Quarantine bad IDs and dates with a reason",
    "Dedup by Complaint ID: latest ingestion wins",
    "Derive month, issue family, referral interval, lineage",
    "Curated Parquet by year/month + 6 aggregates",
  ], 15), { x: 7.5, y: 2.0, w: 5.2, h: 4.5, color: C.text1, valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "spark steps" });
}

// ================================================================ 7 Quality gate
{
  const s = content("Fourteen quality checks were fixed before any analysis", "Platform",
    "Fail-level checks stop the run: nothing is published, MongoDB keeps serving the previous version and the loader refuses a failed curation. Warn-level checks show on the dashboard. All 14 passed on the final run.");
  const rows = [
    ["Check", "Level", "Result"],
    ["Complaint IDs unique and present", "fail", "0 duplicates"],
    ["Reconciliation balanced", "fail", "difference 0"],
    ["Rejected share ≤ 1%", "fail", "0.0%"],
    ["Timely value valid ≥ 98%", "warn", "100%"],
    ["State valid ≥ 95%", "warn", "99.04%"],
    ["Negative interval ≤ 0.5%", "warn", "0.07% (138, all 2013–14)"],
    ["Freshness lag ≤ 7 days", "warn", "2 days"],
  ];
  s.addTable(rows.map((r, i) => r.map((c, j) => ({ text: c, options: { bold: i === 0, color: i === 0 ? C.background1 : C.text1, fill: { color: i === 0 ? C.text2 : (i % 2 ? C.background1 : C.background2) }, align: "left" } }))),
    { x: 0.6, y: 1.5, w: 7.3, colW: [3.6, 1.0, 2.7], fontSize: 13, rowH: 0.5, border: { type: "none" }, objectName: "quality table" });
  card(s, 8.3, 1.5, 4.4, 5.0, "bad records card", C.accent6);
  s.addText("8 known-bad rows in the dev sample", { x: 8.55, y: 1.7, w: 3.9, h: 0.7, fontSize: 16, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "2023-02-30, future date → quarantined",
    "missing and non-numeric IDs → quarantined",
    "exact and conflicting duplicate → removed",
    "negative interval, state ZZ → flagged",
  ], 14), { x: 8.55, y: 2.45, w: 3.9, h: 2.6, color: C.text1, valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "bad rows" });
  s.addText("3,008 = 600 + 279 + 4 + 2 + 2,123", { x: 8.55, y: 5.25, w: 3.9, h: 0.9, fontSize: 15, bold: true, color: C.accent3, margin: 0, valign: "top", isTextBox: true });
}

// ================================================================ 8 Replay
{
  const s = content("Replaying the same run does not inflate anything", "Platform",
    "Step 5: replay with `python -m processing.spark_curate --mode incremental --api-run-id <id>` then `python -m database.load_mongo`. Dashboard measures identical after every step.");
  const rows = [
    ["Step", "Curated", "MongoDB writes", "Vehicle / Personal on dashboard"],
    ["Before incremental runs", "192,869", "—", "129,327 / 63,542"],
    ["Incremental merge (overlap)", "192,869", "2,683 lineage updates", "129,327 / 63,542"],
    ["Replay of the same responses", "192,869", "0 inserted, 0 replaced", "129,327 / 63,542"],
    ["Second scheduled cycle", "192,869", "new run, same records", "129,327 / 63,542"],
    ["Full rebuild (archive + 2 API runs)", "192,869", "5,366 duplicates removed", "129,327 / 63,542"],
  ];
  s.addTable(rows.map((r, i) => r.map((c, j) => ({ text: c, options: { bold: i === 0, color: i === 0 ? C.background1 : C.text1, fill: { color: i === 0 ? C.text2 : (i % 2 ? C.background1 : C.background2) }, align: j === 0 ? "left" : "center" } }))),
    { x: 0.6, y: 1.5, w: 12.1, colW: [4.0, 1.8, 3.1, 3.2], fontSize: 14, rowH: 0.55, border: { type: "none" }, objectName: "replay table" });
  para(s, "Rule when one Complaint ID arrives with different values: keep the latest ingestion, then API over archive, then the more complete record. The retained row records its run ID and raw object, so any dashboard figure traces back to a file.", { x: 0.6, y: 5.25, w: 12.1, h: 1.2, margin: 0 });
}

// ================================================================ 9 MongoDB
{
  const s = content("Filter-shaped indexes cut scanned documents by over 90%", "Platform",
    "Step 6: show collections (complaints + 6 agg_*), the 8 indexes and one aggregation (issue_mix with within-group shares). Same data and conditions before/after; median of 7 runs on MongoDB 8.0.23. Company query is covered (0 docs examined).");
  s.addChart(pres.charts.BAR, [
    { name: "Before (only _id index)", labels: ["Vehicle trend 2024", "Personal issue mix 12m", "Texas responses 2023+", "One company", "Lookup by ID"], values: [125.2, 136.6, 152.6, 187.6, 78.2] },
    { name: "After serving indexes", labels: ["Vehicle trend 2024", "Personal issue mix 12m", "Texas responses 2023+", "One company", "Lookup by ID"], values: [42.0, 68.7, 56.6, 24.4, 0.5] },
  ], { x: 0.6, y: 1.4, w: 7.4, h: 5.2, barDir: "bar", barGrouping: "clustered", chartColors: ["9AA3AF", HEX.teal], showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: "0.0",
    showLegend: true, legendPos: "b", showTitle: true, title: "Median query time (ms), 192,869 documents", valAxisMinVal: 0, catAxisOrientation: "maxMin", ...chartBase(), objectName: "index benchmark chart" });
  card(s, 8.4, 1.4, 4.3, 5.2, "mongo card");
  s.addText("Serving layer", { x: 8.65, y: 1.6, w: 3.8, h: 0.4, fontSize: 17, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "complaints: _id = Complaint ID, unique index, $jsonSchema validator, BSON dates",
    "6 aggregate collections swapped in atomically",
    "Change-aware upserts: a repeat load writes 0 documents",
    "Docs examined: 192,869 → 11–15 k; lookup → 1",
    "259 MB data + 20 MB indexes: fits Atlas M0",
  ], 14), { x: 8.65, y: 2.1, w: 3.8, h: 4.3, color: C.text1, valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "mongo bullets" });
}

// ================================================================ 10 Trend
pres.addSection({ title: "Findings" });
const years = ["2012", "2013", "2014", "2015", "2016", "2017", "2018", "2019", "2020", "2021", "2022", "2023", "2024", "2025", "2026*"];
{
  const s = content("Complaints tripled since 2018; personal loans grow fastest", "Findings",
    "AQ3. 2026 is partial (to 27 Nov) and the last weeks are understated by the CFPB's publication delay. Jan-Oct 2026 vs Jan-Oct 2025: personal +77%, vehicle +33%. Counts, not rates: growth may reflect borrowing volume or CFPB awareness.");
  s.addChart(pres.charts.LINE, [
    { name: "Vehicle loan", labels: years, values: [1369, 2344, 3523, 4954, 5969, 5955, 5880, 5475, 6966, 7808, 8627, 12794, 13360, 20768, 23535] },
    { name: "Personal loan", labels: years, values: [617, 773, 1811, 2714, 3375, 2911, 2571, 2728, 2862, 3184, 4317, 5266, 6731, 9474, 14208] },
  ], { x: 0.6, y: 1.4, w: 8.2, h: 5.2, chartColors: [HEX.veh, HEX.per], lineSize: 2.5, lineDataSymbol: "circle", lineDataSymbolSize: 6,
    showLegend: true, legendPos: "t", showTitle: true, title: "Published complaints per year (*2026 to 27 Nov)", valAxisLabelFormatCode: "#,##0", ...chartBase(), objectName: "yearly trend chart" });
  stat(s, 9.2, 1.6, 3.5, "×3.5", "vehicle-loan complaints, 2025 vs 2018", C.accent1);
  stat(s, 9.2, 3.25, 3.5, "×3.7", "personal-loan complaints, 2025 vs 2018", C.accent2);
  stat(s, 9.2, 4.9, 3.5, "+77%", "personal loans, Jan–Oct 2026 vs 2025 (vehicle +33%)", C.accent2);
}

// ================================================================ 11 AQ1
{
  const s = content("AQ1: vehicle complaints are servicing, personal are cost", "Findings",
    "Pre-declared question 1, answered live in the Issues view. Shares within each product, Jan 2018-Nov 2026 (vehicle n=105,213, personal n=51,341). Fee and add-on issues exist only on the personal-loan form; vehicle fee complaints (5,382) sit under Managing the loan.");
  const fams = ["Managing the loan & payments", "Payment difficulty & repossession", "End of loan & payoff", "Credit reporting", "Obtaining the loan", "Unexpected fees or interest", "Add-on products"];
  s.addChart(pres.charts.BAR, [
    { name: "Vehicle loan", labels: fams, values: [31.0, 25.3, 16.5, 14.0, 13.3, 0, 0] },
    { name: "Personal loan", labels: fams, values: [20.8, 9.7, 8.2, 12.2, 17.8, 22.8, 8.5] },
  ], { x: 0.6, y: 1.4, w: 8.4, h: 5.3, barDir: "bar", barGrouping: "clustered", chartColors: [HEX.veh, HEX.per], showValue: true, dataLabelPosition: "outEnd",
    dataLabelFormatCode: "0.0\"%\";;\"\"", showLegend: true, legendPos: "t", showTitle: true, title: "Share of each product's complaints (%), 2018–2026", catAxisOrientation: "maxMin", valAxisMaxVal: 35, valAxisMinVal: 0, ...chartBase(), objectName: "issue profile chart" });
  s.addText("What stands out", { x: 9.4, y: 1.5, w: 3.3, h: 0.4, fontSize: 17, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "Vehicle: 72.8% is the loan's life cycle; billing problems are half of servicing complaints",
    "Title not released after payoff: 7,738 complaints",
    "Personal: unexpected fees or interest is the #1 issue (22.8%)",
    "Credit reporting is similar for both (14.0% vs 12.2%)",
  ], 14), { x: 9.4, y: 2.0, w: 3.3, h: 4.6, color: C.text1, valign: "top", paraSpaceAfter: 10, isTextBox: true, objectName: "aq1 bullets" });
}

// ================================================================ 12 AQ2
{
  const s = content("AQ2: equal relief, different kind; personal loans slower", "Findings",
    "Pre-declared question 2, answered live in the Company responses view. Relief share is among closed complaints (excludes In progress). Timely % = valid Yes / (Yes + No); 0 missing values. Responses are company-reported.");
  const cats = ["Closed with explanation", "Non-monetary relief", "Monetary relief", "In progress", "Untimely response"];
  s.addChart(pres.charts.BAR, [
    { name: "Vehicle loan", labels: cats, values: [89.3, 6.5, 2.8, 1.0, 0.5] },
    { name: "Personal loan", labels: cats, values: [88.9, 4.4, 4.4, 1.3, 1.0] },
  ], { x: 0.6, y: 1.4, w: 6.6, h: 5.3, barDir: "bar", barGrouping: "clustered", chartColors: [HEX.veh, HEX.per], showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: "0.0",
    showLegend: true, legendPos: "t", showTitle: true, title: "Company response (% of each product's complaints)", catAxisOrientation: "maxMin", valAxisMaxVal: 100, valAxisMinVal: 0, ...chartBase(), objectName: "response chart" });
  stat(s, 7.6, 1.5, 2.4, "9.3%", "vehicle complaints closed with relief", C.accent1, 34);
  stat(s, 10.3, 1.5, 2.4, "8.9%", "personal complaints closed with relief", C.accent2, 34);
  stat(s, 7.6, 3.15, 2.4, "98.2%", "vehicle timely response", C.accent1, 34);
  stat(s, 10.3, 3.15, 2.4, "95.9%", "personal timely response", C.accent2, 34);
  para(s, "Personal loans get monetary relief 1.6× as often (4.4% vs 2.8%). The timeliness gap widened from 1.7 points in 2024 to 2.9 points in 2026.", { x: 7.6, y: 4.95, w: 5.1, h: 1.5, margin: 0, fontSize: 14 });
}

// ================================================================ 13 AQ4 + AQ5
{
  const s = content("Payoff problems get most relief; vehicle lenders concentrated", "Findings",
    "AQ4 diagnostic: payoff/title errors are plausibly easy to fix, while denials and repossessions are decisions lenders defend; the data cannot confirm this. AQ5: counts reflect market share and product mix, not a quality ranking. Santander appears under two legal entities (not merged). States follow population (FL, CA, TX ~10% each).");
  const fams = ["End of loan & payoff", "Credit reporting", "Managing the loan & payments", "Payment difficulty & repossession", "Obtaining the loan"];
  s.addChart(pres.charts.BAR, [
    { name: "Vehicle loan", labels: fams, values: [14.5, 10.4, 9.2, 7.0, 5.7] },
    { name: "Personal loan", labels: fams, values: [12.1, 9.1, 10.3, 6.1, 5.9] },
  ], { x: 0.6, y: 1.4, w: 7.2, h: 5.3, barDir: "bar", barGrouping: "clustered", chartColors: [HEX.veh, HEX.per], showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: "0.0",
    showLegend: true, legendPos: "t", showTitle: true, title: "Closed with relief, by issue family (%), 2018–2026", catAxisOrientation: "maxMin", valAxisMinVal: 0, valAxisMaxVal: 16, ...chartBase(), objectName: "relief chart" });
  card(s, 8.2, 1.4, 4.5, 5.3, "concentration card");
  s.addText("Top-10 company share", { x: 8.45, y: 1.6, w: 4.0, h: 0.4, fontSize: 17, bold: true, color: C.text2, margin: 0, isTextBox: true });
  stat(s, 8.45, 2.1, 1.9, "47.4%", "vehicle loans", C.accent1, 32);
  stat(s, 10.55, 2.1, 1.9, "30.5%", "personal loans", C.accent2, 32);
  s.addText(bullets([
    "Leaders: Ally 7.3%, Santander 5.7% (vehicle); Affirm 8.6%, OneMain 4.3% (personal)",
    "Web 88.8% vs 86.4% of submissions",
  ], 14), { x: 8.45, y: 3.75, w: 4.0, h: 2.8, color: C.text1, valign: "top", paraSpaceAfter: 8, isTextBox: true, objectName: "aq5 bullets" });
}

// ================================================================ 14 Dashboard
pres.addSection({ title: "Close" });
{
  const s = content("The dashboard answers both questions live", "Close",
    "Step 7: live in Streamlit. Overview → Issues (AQ1) → Company responses (AQ2). Point at the header: data to 27 Nov 2026, refresh time, quality status. Seven filters: date, product, sub-product, issue family, state (incl. missing), channel, company.");
  s.addImage({ path: REPO + "/docs/screenshots/dash_2_issues.png", x: 0.6, y: 1.4, w: 7.95, h: 5.3, objectName: "dashboard issues screenshot", altText: "Streamlit dashboard, Issues view comparing issue-family shares for vehicle and personal loans" });
  s.addText("Five views", { x: 8.95, y: 1.45, w: 3.8, h: 0.4, fontSize: 17, bold: true, color: C.text2, margin: 0, isTextBox: true });
  s.addText(bullets([
    "Overview & trends",
    "Issues with sub-issues",
    "Company responses & timeliness",
    "Geography & companies",
    "Data quality & reconciliation",
  ], 15), { x: 8.95, y: 1.95, w: 3.8, h: 2.6, color: C.text1, valign: "top", paraSpaceAfter: 6, isTextBox: true, objectName: "views list" });
  para(s, "Handles empty selections, invalid dates, missing states and a database outage with plain messages. Aggregates only, never individual complaints.", { x: 8.95, y: 4.6, w: 3.8, h: 2.0, margin: 0, fontSize: 14 });
}

// ================================================================ 15 Limitations & next step
{
  const s = content("What the records cannot show, and what we would build next", "Close",
    "Step 8: two limitations and one improvement. Also mention: the incremental collector was demonstrated against a test double serving real archive records because the CFPB API was unreachable from the build environment.");
  const cols = [
    ["Limitation 1", "Counts are not rates", "No borrower or loan denominators exist, so we compare shares within each product, never lenders' or states' complaint rates.", C.accent5],
    ["Limitation 2", "Labels and publication shift", "Taxonomies changed in 2017 and 2023, and recent weeks are incomplete. Issue comparisons start in 2018; partial periods are labelled.", C.accent5],
    ["Next improvement", "A lender-level denominator", "Join lenders' origination volumes so counts become rates and company comparisons become fair.", C.accent6],
  ];
  cols.forEach(([k, h, t, fill], i) => {
    const x = 0.6 + i * 4.1;
    card(s, x, 1.55, 3.85, 3.6, "card " + k, fill);
    s.addText(k.toUpperCase(), { x: x + 0.3, y: 1.8, w: 3.3, h: 0.35, fontSize: 12, bold: true, color: i === 2 ? C.accent2 : C.accent1, charSpacing: 1, margin: 0, isTextBox: true });
    s.addText(h, { x: x + 0.3, y: 2.2, w: 3.3, h: 0.9, fontSize: 20, bold: true, color: C.text2, fontFace: THEME.headFontFace, margin: 0, valign: "top", isTextBox: true });
    s.addText(t, { x: x + 0.3, y: 3.2, w: 3.3, h: 1.8, fontSize: 15, color: C.text1, margin: 0, valign: "top", isTextBox: true });
  });
  s.addText("Repository: ingestion/ · processing/ · database/ · analytics/ · dashboard/ · tests/ (58 passing) · config/ · docs/", { x: 0.6, y: 5.5, w: 12.1, h: 0.4, fontSize: 14, color: C.accent4, margin: 0, isTextBox: true });
}

// ================================================================ 16 Q&A
{
  const s = pres.addSlide({ masterName: "SECTION_DARK", sectionTitle: "Close" });
  s.addText("Questions", { placeholder: "title" });
  s.addText("Every figure in this deck traces to a named MongoDB query, a curated run and a raw object with its checksum.", { placeholder: "sub" });
}

(async () => {
  await pres.writeFile({ fileName: "/home/claude/deck/CFPB_Option6_Vehicle_vs_Personal_Loans.pptx" });
  await applyTheme("/home/claude/deck/CFPB_Option6_Vehicle_vs_Personal_Loans.pptx", THEME);
  console.log("written");
})();
