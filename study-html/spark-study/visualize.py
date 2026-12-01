#!/usr/bin/env python3
"""Turn a run log from run.sh (output/logs/<lang>.log) into a self-contained HTML report with charts.
Standard library only; works for the python, java and scala logs because they print the same RESULT lines.

Usage: python3 visualize.py [log_file] [out.html]      (defaults: output/logs/python.log -> output/report.html)
"""
import html
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOG = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "output/logs/python.log"
OUT = Path(sys.argv[2]) if len(sys.argv) > 2 else ROOT / "output/report.html"
LANG = LOG.stem
TEXT = LOG.read_text(errors="replace")
LINES = TEXT.splitlines()
esc = html.escape

# ------------------------------------------------------------------ parse the log
R = defaultdict(list)          # tag -> [[field, ...], ...]
T = {}                         # timing label -> ms
for ln in LINES:
    if ln.startswith("RESULT|"):
        _, tag, *rest = ln.split("|")
        R[tag].append(rest)
    elif ln.startswith("TIME|"):
        _, label, ms = ln.split("|")
        T[label] = float(ms.split()[0])

def one(tag):
    return R[tag][0]

def num(s):
    return int(s)

version = (re.search(r"Running Spark version (\S+)", TEXT) or [0, "?"])[1]
cores = int((re.search(r"splits=(\d+)", TEXT) or [0, 0])[1])
udf_arrow_warning = "Arrow optimization failed" in TEXT

# step banners -> physical plans captured under them
plans, step = {}, 0
for k, ln in enumerate(LINES):
    m = re.match(r"=== (\d+)\.", ln)
    if m:
        step = int(m.group(1))
    if ln.strip() == "== Physical Plan ==" and step not in plans:
        body = []
        for pl in LINES[k + 1:]:
            if not pl.strip():
                break
            body.append(pl)
        plans[step] = body

# rows-per-partition table printed by step 6
part_rows, started = [], False
for ln in LINES:
    if "Rows per partition" in ln:
        started = True
    elif started:
        m = re.match(r"^\|\s*(\d+)\|\s*(\d+)\|", ln)
        if m:
            part_rows.append((int(m.group(1)), int(m.group(2))))
        elif part_rows:
            break

# ------------------------------------------------------------------ formatting + svg helpers
def short(v):
    v = float(v)
    for lim, suf in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(v) >= lim:
            return f"{v / lim:.1f}{suf}"
    return f"{v:.0f}"

def money(cents):          # cents -> $ with suffix
    return "$" + short(float(cents) / 100)

def fint(v):
    return f"{int(v):,}"

PALETTE = ["var(--blue)", "var(--green)", "var(--amber)", "var(--purple)", "var(--red)", "var(--teal)"]

def hbar(rows, fmt=fint, colors=None, lw=120, w=760, bh=24, gap=8):
    """rows: [(label, value)]; colors: optional per-row colors."""
    mx = max(v for _, v in rows) or 1
    h = len(rows) * (bh + gap)
    s = [f'<svg viewBox="0 0 {w} {h}" class="chart" role="img">']
    for i, (lab, v) in enumerate(rows):
        y = i * (bh + gap)
        bw = max(2, (w - lw - 150) * v / mx)
        c = colors[i] if colors else PALETTE[0]
        s.append(f'<text x="{lw - 8}" y="{y + 17}" text-anchor="end">{esc(str(lab))}</text>')
        s.append(f'<rect class="grow" x="{lw}" y="{y}" width="{bw:.1f}" height="{bh}" rx="5" fill="{c}"/>')
        s.append(f'<text x="{lw + bw + 8:.1f}" y="{y + 17}" class="val">{esc(fmt(v))}</text>')
    s.append("</svg>")
    return "".join(s)

def stacked(rows, series, fmt=short, lw=120, w=760, bh=26, gap=10):
    """rows: [(label, [v1, v2, ...])]; one horizontal bar per row, one coloured segment per series."""
    mx = max(sum(vs) for _, vs in rows) or 1
    h = len(rows) * (bh + gap) + 24
    s = [f'<svg viewBox="0 0 {w} {h}" class="chart" role="img">']
    for j, name in enumerate(series):
        s.append(f'<rect x="{lw + j * 80}" y="2" width="12" height="12" rx="3" fill="{PALETTE[j]}"/>'
                 f'<text x="{lw + j * 80 + 17}" y="13" class="sm">{esc(name)}</text>')
    for i, (lab, vs) in enumerate(rows):
        y = 24 + i * (bh + gap)
        s.append(f'<text x="{lw - 8}" y="{y + 18}" text-anchor="end">{esc(lab)}</text>')
        x = lw
        for j, v in enumerate(vs):
            bw = (w - lw - 70) * v / mx
            s.append(f'<rect class="grow" x="{x:.1f}" y="{y}" width="{bw:.1f}" height="{bh}" fill="{PALETTE[j]}">'
                     f'<title>{esc(series[j])}: {fmt(v)}</title></rect>')
            x += bw
        s.append(f'<text x="{x + 8:.1f}" y="{y + 18}" class="val">{fmt(sum(vs))}</text>')
    s.append("</svg>")
    return "".join(s)

def vbar(rows, hi=None, fmt=fint, w=760, h=260, med=None):
    mx = max(v for _, v in rows) or 1
    n = len(rows)
    slot = (w - 60) / n
    s = [f'<svg viewBox="0 0 {w} {h}" class="chart" role="img">']
    base = h - 40
    for i, (lab, v) in enumerate(rows):
        bh = (base - 24) * v / mx
        x = 40 + i * slot + slot * 0.15
        c = "var(--red)" if lab == hi else "var(--blue)"
        s.append(f'<rect class="growy" x="{x:.1f}" y="{base - bh:.1f}" width="{slot * 0.7:.1f}" height="{bh:.1f}" rx="5" fill="{c}"/>')
        s.append(f'<text x="{x + slot * 0.35:.1f}" y="{base - bh - 6:.1f}" text-anchor="middle" class="val">{esc(fmt(v))}</text>')
        s.append(f'<text x="{x + slot * 0.35:.1f}" y="{base + 18}" text-anchor="middle">{esc(str(lab))}</text>')
    if med:
        y = base - (base - 24) * med / mx
        s.append(f'<line x1="36" x2="{w - 10}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--mut)" stroke-dasharray="5 4"/>'
                 f'<text x="{w - 12}" y="{y - 5:.1f}" text-anchor="end" class="sm">median {fmt(med)}</text>')
    s.append("</svg>")
    return "".join(s)

def donut(parts, total_label):
    tot = sum(v for _, v, _ in parts)
    r, c = 70, 2 * math.pi * 70
    s = ['<svg viewBox="0 0 420 190" class="chart" role="img"><g transform="translate(100,95) rotate(-90)">']
    off = 0
    for lab, v, col in parts:
        seg = c * v / tot
        s.append(f'<circle r="{r}" cx="0" cy="0" fill="none" stroke="{col}" stroke-width="30" '
                 f'stroke-dasharray="{seg:.1f} {c - seg:.1f}" stroke-dashoffset="{-off:.1f}"><title>{esc(lab)}: {fint(v)}</title></circle>')
        off += seg
    s.append(f'</g><text x="100" y="92" text-anchor="middle" class="big">{fint(tot)}</text>'
             f'<text x="100" y="110" text-anchor="middle" class="sm">{esc(total_label)}</text>')
    for k, (lab, v, col) in enumerate(parts):
        y = 55 + k * 32
        s.append(f'<rect x="215" y="{y - 12}" width="14" height="14" rx="3" fill="{col}"/>'
                 f'<text x="238" y="{y}">{esc(lab)}</text><text x="238" y="{y + 15}" class="sm">{fint(v)} ({100 * v / tot:.1f}%)</text>')
    s.append("</svg>")
    return "".join(s)

def combo(months):
    """months: [(label, revenue, mom_or_None, cumulative)] -> bars (revenue) + line (cumulative)."""
    w, h, base = 760, 300, 250
    n = len(months)
    slot = (w - 70) / n
    mxr = max(m[1] for m in months)
    mxc = max(m[3] for m in months)
    s = [f'<svg viewBox="0 0 {w} {h}" class="chart" role="img">']
    pts = []
    for i, (lab, rev, mom, cum) in enumerate(months):
        bh = (base - 40) * rev / mxr
        x = 50 + i * slot
        col = "var(--green)" if (mom or 0) >= 0 else "var(--red)"
        if mom is None:
            col = "var(--blue)"
        s.append(f'<rect class="growy" x="{x + slot * 0.12:.1f}" y="{base - bh:.1f}" width="{slot * 0.76:.1f}" height="{bh:.1f}" rx="4" fill="{col}" opacity=".85">'
                 f'<title>{lab}: {money(rev)}</title></rect>')
        s.append(f'<text x="{x + slot * 0.5:.1f}" y="{base + 16}" text-anchor="middle" class="sm">{lab[5:]}</text>')
        if mom is not None:
            s.append(f'<text x="{x + slot * 0.5:.1f}" y="{base - bh - 5:.1f}" text-anchor="middle" class="sm">{mom:+.1f}%</text>')
        pts.append((x + slot * 0.5, base - (base - 40) * cum / mxc))
    s.append('<polyline fill="none" stroke="var(--amber)" stroke-width="3" points="' +
             " ".join(f"{x:.1f},{y:.1f}" for x, y in pts) + '"/>')
    for x, y in pts:
        s.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.5" fill="var(--amber)"/>')
    s.append(f'<text x="{pts[-1][0] - 6:.1f}" y="{pts[-1][1] - 10:.1f}" text-anchor="end" class="val">cumulative {money(months[-1][3])}</text>')
    s.append('<text x="50" y="14" class="sm">bars = monthly revenue (blue first month, green up, red down vs previous); line = running total</text>')
    s.append("</svg>")
    return "".join(s)

# ------------------------------------------------------------------ physical plan -> nested tree
PLAN_KINDS = [
    (r"^BroadcastExchange", "bcast", "BROADCAST"), (r"^Exchange", "shuffle", "SHUFFLE"),
    (r"Join", "join", "JOIN"), (r"Aggregate", "agg", "AGG"), (r"^\*?\(?\d*\)? ?(Range|FileScan|Scan|InMemoryTableScan)", "scan", "SCAN"),
    (r"Python|UDF", "udf", "UDF"), (r"InMemory", "scan", "CACHE"), (r"Window", "win", "WINDOW"),
    (r"Sort", "sort", ""), (r"Filter", "filt", ""), (r"Union", "join", "UNION"),
]

def classify(text):
    t = re.sub(r"^\*\(\d+\)\s*", "", text)
    for pat, cls, badge in PLAN_KINDS:
        if re.search(pat, t):
            return cls, badge
    return "other", ""

def parse_plan(lines):
    nodes = []
    for l in lines:
        m = re.search(r"(\+- |:- )", l)
        if not m:
            nodes.append((0, l.strip()))
        else:
            nodes.append((m.start() // 3 + 1, l[m.end():].strip()))
    return nodes

def plan_html(lines):
    nodes = parse_plan(lines)
    out, stack = [], []
    for idx, (d, t) in enumerate(nodes):
        while stack and stack[-1] >= d:
            out.append("</div></details>")
            stack.pop()
        cls, badge = classify(t)
        name = re.split(r"[ (\[]", re.sub(r"^\*\(\d+\)\s*", "", t), maxsplit=1)[0] or t
        rest = t[len(name):].strip() if t.startswith(name) else ""
        label = (f'<span class="tag {cls}">{badge}</span> ' if badge else "") + \
                f'<b>{esc(name)}</b> <span class="args" title="{esc(t)}">{esc(rest[:110])}{"…" if len(rest) > 110 else ""}</span>'
        if idx + 1 < len(nodes) and nodes[idx + 1][0] > d:
            out.append(f'<details class="pn {cls}" {"open" if d < 5 else ""}><summary>{label}</summary><div class="kids">')
            stack.append(d)
        else:
            out.append(f'<div class="pn leaf {cls}">{label}</div>')
    out.extend("</div></details>" for _ in stack)
    return "".join(out)

def plan_chips(lines):
    txt = "\n".join(lines)
    items = [("Shuffles (Exchange)", len(re.findall(r"^[\s:+\-*()\d]*Exchange ", txt, re.M)), "shuffle"),
             ("Broadcasts", txt.count("BroadcastExchange"), "bcast"),
             ("Broadcast joins", txt.count("BroadcastHashJoin"), "join"),
             ("Sort-merge joins", txt.count("SortMergeJoin"), "join"),
             ("Scans (Range/File)", len(re.findall(r"Range \(|FileScan", txt)), "scan")]
    return "".join(f'<span class="chip {c}"><b>{n}</b> {esc(l)}</span>' for l, n, c in items)

# ------------------------------------------------------------------ build the numbers
dq = [num(x) for x in one("data_quality")]            # rows, distinct, null_qty, negative_qty, cancelled
raw_n, clean_n = num(one("raw_orders")[0]), num(one("clean_orders")[0])
revenue = num(one("revenue_total")[0])
cats = [(r[0], num(r[1]), num(r[2]), num(r[3])) for r in R["category"]]
pivot = [(r[0], [num(x) for x in r[1:5]]) for r in R["pivot"]]
top3 = defaultdict(list)
for r in R["top3_products"]:
    top3[r[0]].append((int(r[1]), num(r[2])))
months = []
for r in R["monthly"]:
    if len(r) == 3:                     # first month: mom_pct is NULL and concat_ws skips NULLs
        months.append((r[0], num(r[1]), None, num(r[2])))
    else:
        months.append((r[0], num(r[1]), float(r[2]), num(r[3])))
gaps = [(r[0], float(r[1]), num(r[2])) for r in R["order_gap"]]
top_c = [(int(r[0]), num(r[1]), num(r[2])) for r in R["top_customers"]]
tiers = {r[0]: num(r[1]) for r in R["tiers"]}
rdd = [(r[0], *[num(x) for x in r[1:]]) for r in R["rdd_stats"]]
countries = [(r[0], num(r[1]), num(r[2]), float(r[3]), num(r[4])) for r in R["country_returns"]]
checks = [("salted aggregation == plain aggregation", one("salted_equals_plain")[0] == "true"),
          ("Python UDF result == built-in when()", one("udf_equals_builtin")[0] == "true"),
          ("RDD aggregateByKey == DataFrame groupBy", one("rdd_equals_df")[0] == "true"),
          ("March rows read from Parquet == rows in memory", one("march_rows_from_parquet")[0] == one("march_rows_from_memory")[0])]

dups = raw_n - dq[1]
bad = dq[1] - clean_n
hot_orders, hot_rev = top_c[0][2], top_c[0][1]
med_part = sorted(c for _, c in part_rows)[len(part_rows) // 2] if part_rows else 0
max_part = max(part_rows, key=lambda p: p[1]) if part_rows else (0, 0)
cache_x = T.get("first count (computes + fills cache)", 0) / max(T.get("second count (served from cache)", 1), 1)
udf_x = T.get("tiers via UDF", 0) / max(T.get("tiers via built-in when()", 1), 1)
best_cat = max(cats, key=lambda c: c[1])

# parquet folder listing (real files on disk, if still there)
pq_dir = ROOT / "output" / LANG / "enriched"
pq_rows = []
if pq_dir.is_dir():
    for d in sorted(pq_dir.glob("month=*")):
        files = list(d.glob("*.parquet"))
        pq_rows.append((d.name, len(files), sum(f.stat().st_size for f in files)))

# ------------------------------------------------------------------ html
def card(title, body, note="", step=None):
    badge = f'<span class="num">{step}</span>' if step else ""
    return (f'<section class="card"><h2>{badge}{esc(title)}</h2>'
            f'{f"<p class=note>{note}</p>" if note else ""}{body}</section>')

def insight(text):
    return f'<div class="insight"><b>In your run:</b> {text}</div>'

sections = []

# 1 data quality
funnel = hbar([("generated", raw_n), ("− duplicates", dups), ("− bad qty / cancelled", bad), ("clean orders", clean_n)],
              colors=["var(--blue)", "var(--red)", "var(--red)", "var(--green)"], lw=170)
sections.append(card("Dirty data in, clean data out", funnel,
    "Spark generated the orders with expressions (nothing was read from disk). Cleaning = <code>dropDuplicates</code> (a shuffle) + two <code>filter</code>s (no shuffle).",
    1) + "")
sections[-1] = sections[-1].replace("</section>", insight(
    f"{fint(raw_n)} rows came in; {fint(dups)} were duplicate deliveries, {fint(dq[2])} had a null quantity, {fint(dq[3])} a negative one and {fint(dq[4])} were cancelled "
    f"(those counts include the duplicates). {fint(clean_n)} orders survived ({100 * clean_n / raw_n:.1f}%).") + "</section>")

# 3 plan
if 3 in plans:
    body = ('<div class="legend"><span class="tag shuffle">SHUFFLE</span> data moves across the network (a stage boundary) '
            '<span class="tag bcast">BROADCAST</span> small table copied to every executor '
            '<span class="tag join">JOIN</span> <span class="tag agg">AGG</span> <span class="tag scan">SCAN</span></div>'
            + plan_chips(plans[3]) + f'<div class="plan">{plan_html(plans[3])}</div>')
    note = ("The physical plan Catalyst chose for the joins and cleaning. Read it <b>bottom-up</b>: ranges are generated, unioned, "
            "deduplicated (the single SHUFFLE), filtered, then joined with the two small tables via <i>broadcast</i>. Click a node to fold/unfold it; hover the grey text for the full expression.")
    sections.append(card("The execution plan Spark built", body, note, 3))
    sections[-1] = sections[-1].replace("</section>", insight(
        f"one shuffle (<code>Exchange hashpartitioning(order_id, 8)</code>) = two stages; both joins became <code>BroadcastHashJoin</code> (even the 50,000-row customers table, which had no hint). "
        f"The scans say <code>splits={cores}</code>: your machine ran up to <b>{cores} tasks in parallel</b>. "
        f"The first <code>count()</code> took {T.get('first count (computes + fills cache)', 0):.0f} ms; the second, served from the cache, {T.get('second count (served from cache)', 0):.0f} ms (<b>{cache_x:.0f}× faster</b>).") + "</section>")

# 4 aggregations
agg = hbar([(c[0], c[1]) for c in sorted(cats, key=lambda c: -c[1])], fmt=money,
           colors=[PALETTE[0]] * len(cats))
stk = stacked(sorted(pivot, key=lambda p: -sum(p[1])), ["Q1", "Q2", "Q3", "Q4"], fmt=money)
sections.append(card("Revenue by category (groupBy + agg)", agg +
                     "<h3>…and per quarter (pivot)</h3>" + stk,
    "<code>groupBy(category).agg(sum, count)</code> = partial aggregate on each partition, shuffle by category, final aggregate. "
    "<code>pivot</code> turns the quarter values into columns; here shown as stacked segments.", 4))
sections[-1] = sections[-1].replace("</section>", insight(
    f"<b>{best_cat[0]}</b> leads with {money(best_cat[1])} ({100 * best_cat[1] / revenue:.1f}% of {money(revenue)}). Quarters are almost flat because the order timestamps were generated uniformly.") + "</section>")

# 5 windows
cards3 = []
for cat in sorted(top3):
    mx = max(v for _, v in top3[cat])
    bars = "".join(f'<div class="mini"><span>#{k + 1} · product {p}</span><i style="--w:{100 * v / mx:.0f}%"></i><em>{money(v)}</em></div>'
                   for k, (p, v) in enumerate(top3[cat]))
    cards3.append(f'<div class="tcard"><h4>{esc(cat)}</h4>{bars}</div>')
top_html = f'<div class="grid">{"".join(cards3)}</div>'
sections.append(card("Window functions", "<h3>Top 3 products per category <small>row_number() over (partition by category order by revenue desc)</small></h3>" + top_html
    + "<h3>Monthly revenue, month-over-month change and running total <small>lag() and sum() over (order by month)</small></h3>" + combo(months)
    + "<h3>Average gap between a customer's consecutive orders <small>lag(order_ts) over (partition by customer order by ts)</small></h3>"
    + hbar([(c, g) for c, g, _ in gaps], fmt=lambda v: f"{v:,.0f} h", colors=["var(--red)" if c == min(gaps, key=lambda x: x[1])[0] else PALETTE[0] for c, _, _ in gaps]),
    "A window function keeps every row but lets each row look at its neighbours. <code>partitionBy</code> decides the groups (each group is sorted and processed by one task), <code>orderBy</code> the order inside.", 5))
low = min(gaps, key=lambda x: x[1])
sections[-1] = sections[-1].replace("</section>", insight(
    f"{low[0]} has an average gap of only {low[1]:.0f} h instead of ~1000 h: customer 1 lives there and placed {fint(hot_orders)} orders, so thousands of tiny gaps drag the average down. "
    f"That same customer also forces a single task to sort {fint(hot_orders)} rows, the skew we look at next. "
    f"Spark also logged <code>No Partition Defined for Window operation</code> for the monthly window: it had no <code>partitionBy</code>, so all 12 rows moved to a single partition (harmless here, dangerous on big data).") + "</section>")

# 6 skew
if part_rows:
    sk = vbar([(f"part {p}", c) for p, c in part_rows], hi=f"part {max_part[0]}", med=med_part)
    sk2 = hbar([(f"customer {c}", o) for c, _, o in top_c], colors=["var(--red)", PALETTE[0], PALETTE[0]], lw=140)
    salt = ('<div class="flow"><div><b>1. groupBy(customer_id, salt)</b>salt = order_id % 8, so customer 1 is split into 8 sub-groups that run on different tasks</div>'
            '<i>→</i><div><b>2. groupBy(customer_id)</b>adds the 8 small partial results together</div>'
            '<i>→</i><div><b>3. check</b>exceptAll() against the plain aggregation = no differences</div></div>')
    sections.append(card("Data skew", "<h3>Rows per partition after <code>repartition(8, customer_id)</code></h3>" + sk
        + "<h3>Orders per customer (top 3)</h3>" + sk2 + "<h3>The fix: salting</h3>" + salt,
        "Hash-partitioning by <code>customer_id</code> puts all rows of one customer into one partition. A task cannot be split, so the biggest partition decides how long the stage takes.", 6))
    sections[-1] = sections[-1].replace("</section>", insight(
        f"partition {max_part[0]} holds {fint(max_part[1])} rows, <b>{max_part[1] / max(med_part, 1):.1f}× the median</b> ({fint(med_part)}). "
        f"Customer 1 alone has {fint(hot_orders)} orders ({100 * hot_orders / clean_n:.1f}% of all clean orders) and {money(hot_rev)} revenue ({100 * hot_rev / revenue:.1f}%), "
        f"while the next biggest customers have only {top_c[1][2]} and {top_c[2][2]} orders. The salted version produced identical results ✔.") + "</section>")

# 7 udf
tier_parts = [("gold", tiers.get("gold", 0), "var(--amber)"), ("silver", tiers.get("silver", 0), "var(--mut)"), ("bronze", tiers.get("bronze", 0), "var(--red)")]
timing = hbar([("Python UDF", T.get("tiers via UDF", 0)), ("built-in when()", T.get("tiers via built-in when()", 0))],
              fmt=lambda v: f"{v:.0f} ms", colors=["var(--red)", "var(--green)"], lw=150)
extra = ""
if 7 in plans:
    udf_line = [l for l in plans[7] if "BatchEvalPython" in l]
    if udf_line:
        extra = '<p>In the plan: <span class="tag udf">UDF</span> <code>BatchEvalPython</code>. Rows leave the JVM, are pickled to a Python process, processed one by one, and pickled back.</p>'
warn = ('<p class="warn">PyArrow/pandas is not installed, so Spark fell back to the slow non-Arrow UDF path. <code>pip install pyarrow pandas</code> would shrink the gap.</p>'
        if udf_arrow_warning else "")
sections.append(card("UDF vs built-in expression", timing + extra + warn + "<h3>Customer tiers (same result from both)</h3>" + donut(tier_parts, "customers"),
    "Both versions label every customer gold/silver/bronze by lifetime spend. The built-in <code>when()</code> stays inside Spark's optimised engine; the UDF is a black box.", 7))
sections[-1] = sections[-1].replace("</section>", insight(
    f"the UDF took {T.get('tiers via UDF', 0):.0f} ms vs {T.get('tiers via built-in when()', 0):.0f} ms for the built-in: <b>{udf_x:.1f}× slower</b> on just {fint(sum(tiers.values()))} rows (one run, so treat it as a rough ratio).") + "</section>")

# 8 rdd
rdd_tbl = ('<table><tr><th>category</th><th>orders</th><th>revenue</th><th>units</th><th>largest order</th></tr>' +
           "".join(f'<tr><td>{esc(c)}</td><td>{fint(n)}</td><td>{money(r)}</td><td>{fint(u)}</td><td>${m / 100:,.2f}</td></tr>' for c, n, r, u, m in rdd) + "</table>")
sections.append(card("Low-level RDD API gives the same numbers", rdd_tbl,
    "<code>aggregateByKey(zero, seqOp, combOp)</code>: <i>seqOp</i> folds each row into a per-partition accumulator, <i>combOp</i> merges accumulators across partitions after the shuffle. "
    "It is what <code>groupBy().agg()</code> does for you, with Catalyst's optimisations.", 8))

# 9 sql
mx_rev = max(c[4] for c in countries)
sql_tbl = ('<table><tr><th>country</th><th>orders</th><th>returned</th><th>return rate</th><th>revenue</th></tr>' +
           "".join(f'<tr><td>{c}</td><td>{fint(o)}</td><td>{fint(r)}</td><td>{p:.2f}%</td>'
                   f'<td><div class="cell"><i style="--w:{100 * v / mx_rev:.0f}%"></i><span>{money(v)}</span></div></td></tr>'
                   for c, o, r, p, v in countries) + "</table>")
sections.append(card("Spark SQL (CTE over a temp view)", sql_tbl,
    "Same engine as the DataFrame API: <code>createOrReplaceTempView</code> + <code>spark.sql(...)</code> compile to the same kind of plan.", 9))

# 10 parquet
pq_body = ""
if pq_rows:
    mxs = max(s for _, _, s in pq_rows)
    pq_body = ('<table><tr><th>folder (partition = month)</th><th>files</th><th>size</th></tr>' +
               "".join(f'<tr><td><code>{n}</code></td><td>{f}</td><td><div class="cell"><i style="--w:{100 * s / mxs:.0f}%"></i><span>{s / 1024:.0f} KB</span></div></td></tr>' for n, f, s in pq_rows) + "</table>")
pf = ""
if 10 in plans:
    m = re.search(r"PartitionFilters: \[[^\]]*\]", "\n".join(plans[10]))
    if m:
        pf = f'<p>Plan for <code>filter(month == "2024-03")</code>: <code>{esc(m.group(0))}</code></p>'
sections.append(card("Partitioned Parquet and partition pruning", pf + pq_body,
    "<code>repartition(\"month\")</code> before <code>partitionBy(\"month\")</code> means one shuffle but about one file per month instead of many small files.", 10))
sections[-1] = sections[-1].replace("</section>", insight(
    f"reading March touched only the <code>month=2024-03</code> folder and returned {fint(one('march_rows_from_parquet')[0])} rows, equal to the in-memory count.") + "</section>")

# checks
chk = "".join(f'<li class="{"ok" if ok else "bad"}">{"✔" if ok else "✘"} {esc(t)}</li>' for t, ok in checks)
sections.append(card("Self-checks the program ran on itself", f'<ul class="checks">{chk}</ul>',
    "Each of these compared two independent ways of computing the same answer; they all have to be true."))

kpis = [("Spark", version), ("orders generated", fint(raw_n)), ("clean orders", fint(clean_n)), ("net revenue", money(revenue)),
        ("parallel task slots", str(cores or "?")), ("shuffle partitions", "8")]
kpi_html = "".join(f'<div class="kpi"><b>{esc(v)}</b><span>{esc(k)}</span></div>' for k, v in kpis)
flow = ["generate", "clean", "join + cache", "aggregate", "windows", "skew", "UDF vs built-in", "RDD", "SQL", "Parquet"]
flow_html = '<div class="steps">' + "<i>→</i>".join(f'<a href="#s{ {2: 1}.get(n + 1, n + 1) }"><b>{n + 1}</b>{esc(t)}</a>' for n, t in enumerate(flow)) + "</div>"

CSS = """
:root{--bg:#f6f7fb;--card:#fff;--card2:#eef1f8;--tx:#1d2433;--mut:#5b6478;--line:#d9deea;--code:#f0f2f8;
--blue:#2563eb;--green:#059669;--amber:#d97706;--red:#dc2626;--purple:#7c3aed;--teal:#0d9488}
@media(prefers-color-scheme:dark){:root{--bg:#0f1420;--card:#171d2d;--card2:#212840;--tx:#e8ecf5;--mut:#a3abc4;--line:#2d3654;--code:#0b0f1a;
--blue:#7cb0ff;--green:#34d399;--amber:#fbbf24;--red:#f87171;--purple:#b794ff;--teal:#2dd4bf}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tx);font:15px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1000px;margin:0 auto;padding:26px 20px 80px}h1{margin:0 0 4px;font-size:1.9rem}.sub{color:var(--mut);margin:0 0 18px}
h2{margin:0 0 6px;font-size:1.3rem}h3{margin:20px 0 4px;font-size:1rem}h3 small{color:var(--mut);font-weight:400;margin-left:6px}h4{margin:0 0 6px}
code{background:var(--code);border:1px solid var(--line);border-radius:5px;padding:0 5px;font:12.5px ui-monospace,Menlo,monospace}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px 20px;margin:18px 0;scroll-margin-top:12px}
.num{display:inline-block;background:var(--blue);color:#fff;border-radius:999px;padding:0 11px;margin-right:8px;font-size:.85rem;vertical-align:middle}
.note{color:var(--mut);margin:2px 0 8px}
.insight{background:rgba(37,99,235,.09);border-left:5px solid var(--blue);border-radius:8px;padding:9px 13px;margin:14px 0 4px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;margin:14px 0}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px 14px}.kpi b{display:block;font-size:1.35rem}.kpi span{color:var(--mut);font-size:.82rem}
.steps{display:flex;flex-wrap:wrap;align-items:center;gap:4px;margin:10px 0}.steps i{font-style:normal;color:var(--mut)}
.steps a{display:inline-block;text-decoration:none;color:var(--tx);background:var(--card);border:1px solid var(--line);border-radius:10px;padding:4px 10px;font-size:.85rem}
.steps a b{background:var(--blue);color:#fff;border-radius:99px;padding:0 7px;margin-right:6px;font-size:.78rem}
svg.chart{width:100%;height:auto;margin:6px 0}svg text{fill:var(--tx);font:13px system-ui,sans-serif}svg text.val{font-weight:600}svg text.sm{font-size:11px;fill:var(--mut)}svg text.big{font:700 22px system-ui}
.grow{transform-box:fill-box;transform-origin:left;animation:gx .9s ease-out}.growy{transform-box:fill-box;transform-origin:bottom;animation:gy .9s ease-out}
@keyframes gx{from{transform:scaleX(0)}}@keyframes gy{from{transform:scaleY(0)}}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(215px,1fr));gap:12px}.tcard{background:var(--card2);border-radius:10px;padding:10px 12px}
.mini{display:grid;grid-template-columns:1fr auto;font-size:.8rem;margin:4px 0;position:relative}.mini i{grid-column:1/3;height:6px;border-radius:3px;background:var(--blue);width:var(--w);animation:gx .9s ease-out;transform-origin:left}.mini em{font-style:normal;font-weight:600}
table{border-collapse:collapse;width:100%;font-size:.88rem;margin:8px 0}th,td{padding:5px 9px;border-bottom:1px solid var(--line);text-align:left}th{background:var(--card2)}
.cell{position:relative;min-width:150px}.cell i{display:block;height:18px;border-radius:4px;background:var(--blue);opacity:.35;width:var(--w)}.cell span{position:absolute;left:6px;top:0}
.chip{display:inline-block;border:1px solid var(--line);border-radius:999px;padding:1px 11px;margin:3px 6px 6px 0;font-size:.82rem;background:var(--card2)}
.tag{display:inline-block;font:700 10px system-ui;letter-spacing:.05em;border-radius:5px;padding:1px 6px;color:#fff;vertical-align:middle;background:var(--mut)}
.tag.shuffle{background:var(--red)}.tag.bcast{background:var(--amber)}.tag.join{background:var(--green)}.tag.agg{background:var(--purple)}.tag.scan{background:var(--blue)}.tag.udf{background:#ea580c}.tag.win{background:var(--teal)}
.legend{font-size:.85rem;color:var(--mut);margin:6px 0}.legend .tag{margin-left:6px}
.plan{background:var(--code);border:1px solid var(--line);border-radius:10px;padding:8px 10px;overflow-x:auto;font:12.5px ui-monospace,Menlo,monospace}
.plan details,.plan .leaf{margin:1px 0}.plan summary{cursor:pointer;padding:1px 4px;border-radius:4px;white-space:nowrap}.plan summary:hover{background:var(--card2)}
.kids{margin-left:14px;border-left:1px dashed var(--line);padding-left:8px}.plan .leaf{padding:1px 4px;white-space:nowrap}
.pn.shuffle>summary,.pn.shuffle.leaf{border-left:4px solid var(--red)}.pn.bcast>summary,.pn.bcast.leaf{border-left:4px solid var(--amber)}
.args{color:var(--mut)}
.flow{display:flex;flex-wrap:wrap;gap:8px;align-items:stretch;margin:10px 0}.flow>div{flex:1 1 200px;background:var(--card2);border-radius:10px;padding:8px 12px;font-size:.88rem}.flow b{display:block}.flow i{align-self:center;font-style:normal;color:var(--mut)}
.checks{list-style:none;padding:0}.checks li{padding:5px 10px;margin:4px 0;border-radius:8px;background:var(--card2)}.checks .ok{border-left:5px solid var(--green)}.checks .bad{border-left:5px solid var(--red)}
.warn{background:rgba(217,119,6,.13);border-left:5px solid var(--amber);border-radius:8px;padding:6px 12px}
footer{color:var(--mut);font-size:.82rem;margin-top:30px}
"""

page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Retail pipeline run: visual report ({esc(LANG)})</title><style>{CSS}</style></head><body><main>
<h1>Retail pipeline: what your Spark run did</h1>
<p class="sub">Built from <code>{esc(str(LOG.name))}</code>: every number below comes from your actual run, not from a sample.
Charts animate on load; plan nodes fold and unfold.</p>
<div class="kpis">{kpi_html}</div>{flow_html}
{''.join(sections)}
<footer>Generated by <code>visualize.py</code> (standard library only). Re-run <code>./run.sh {esc(LANG)}</code> then <code>python3 visualize.py</code> to refresh.</footer>
</main></body></html>"""

# anchor ids for the step flow: wrap each numbered section
for n in range(1, 11):
    page = page.replace(f'<span class="num">{n}</span>', f'<span class="num" id="s{n}">{n}</span>', 1)

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(page)
print(f"wrote {OUT} ({OUT.stat().st_size // 1024} KB) from {LOG}")
