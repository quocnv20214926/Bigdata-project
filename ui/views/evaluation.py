"""Page 3: Offline quality evaluation & API load test benchmarks."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

DOCS = Path(__file__).resolve().parents[2] / "docs"

METHOD_LABELS = {
    "trending": "Trending (Global)",
    "trending_cat": "Trending (Category)",
    "cooc_last": "sim:cooc (Last Item)",
    "rec_rt": "rec:rt (Time-Decayed)",
    "api": "/recommend (Full API)",
}
PERCENT = st.column_config.NumberColumn(format="percent")


def load(name: str):
    path = DOCS / name
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def kpi_box(label: str, value: str, note: str = "") -> None:
    st.markdown(
        f'<div class="kpi-card">'
        f'<div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div>'
        f'<div class="kpi-note">{note}</div>'
        f'</div>',
        unsafe_allow_html=True,
    )


def speed_table(result: dict, group: str, k: int) -> pd.DataFrame:
    rows = []
    for method, r in result["results"].get(group, {}).items():
        rows.append({
            "Method": METHOD_LABELS.get(method, method),
            f"HR@{k}": r[f"hr@{k}"],
            f"NDCG@{k}": r[f"ndcg@{k}"],
            "Coverage": r["coverage"],
            "Targets": r["targets"],
        })
    return pd.DataFrame(rows)


st.markdown(
    '<div class="hero-header">'
    '<div>'
    '<div class="hero-eyebrow">Empirical Benchmarks · Offline & Online</div>'
    '<div class="hero-title">Evaluation & Performance</div>'
    '<div class="hero-sub">Offline next-item replay accuracy, hybrid similarity ablation, Batch ALS model comparison, and Locust API latency benchmarks.</div>'
    '</div>'
    '</div>',
    unsafe_allow_html=True,
)

tab_speed, tab_sim, tab_batch, tab_load = st.tabs([
    "Speed Layer",
    "Hybrid & Similarity Ablation",
    "Batch Layer (ALS)",
    "API Load Test",
])

with tab_speed:
    res = load("eval-pair2-week07.json")
    if res is None:
        st.info("`docs/eval-pair2-week07.json` not found (`streaming/evaluation/replay_eval.py`).")
    else:
        cfg, stats = res["config"], res["stats"]
        all_res = res["results"].get("all", {})
        api_hr10 = all_res.get("api", {}).get("hr@10", 0)
        tr_hr10 = all_res.get("trending", {}).get("hr@10", 0)
        lift = ((api_hr10 / tr_hr10) - 1) * 100 if tr_hr10 else 0

        k1, k2, k3 = st.columns(3)
        with k1:
            kpi_box("/recommend HR@10", f"{api_hr10:.1%}", f"+{lift:.0f}% vs Global Trending ({tr_hr10:.1%})")
        with k2:
            kpi_box("Catalog Coverage", f"{all_res.get('api', {}).get('coverage', 0):.0%}", "Multi-tier fallback active")
        with k3:
            kpi_box("Evaluated Targets", f"{stats['targets']:,}", f"From {stats['events']:,} replayed events")

        c1, c2 = st.columns(2)
        group = c1.selectbox(
            "Target Segment",
            [g for g in ("all", "view", "cart", "purchase", "unseen") if g in res["results"]],
        )
        k = c2.selectbox("Cutoff K", cfg["k"], index=0)
        df = speed_table(res, group, k)
        st.bar_chart(df, x="Method", y=f"HR@{k}", horizontal=True, sort=f"-HR@{k}")
        st.dataframe(df, hide_index=True, use_container_width=True, column_config={"Coverage": PERCENT})

    sweep = [load(f"eval-pair2-week07-halflife-{m}.json") for m in (5, 15, 30, 120)]
    sweep = [s for s in sweep if s]
    if sweep:
        st.markdown("#### Time-Decay Half-Life Sweep (`rec:rt`)")
        rows = [{
            "Half-life (min)": s["config"]["half_life_seconds"] / 60,
            "rec:rt HR@10": s["results"]["all"]["rec_rt"]["hr@10"],
            "/recommend HR@10": s["results"]["all"]["api"]["hr@10"],
            "sim:cooc (Last Item) HR@10": s["results"]["all"]["cooc_last"]["hr@10"],
        } for s in sweep]
        df = pd.DataFrame(rows).sort_values("Half-life (min)")
        st.line_chart(df.set_index("Half-life (min)"))
        st.dataframe(df, hide_index=True, use_container_width=True)

with tab_sim:
    w8_replay = load("eval-week08-replay.json")
    w8_new = load("eval-week08-new.json")
    available_modes = {}
    if w8_replay:
        available_modes["Replay (All Next-Item Targets)"] = w8_replay
    if w8_new:
        available_modes["New-Item Discovery (Unseen Products Only)"] = w8_new

    if available_modes:
        mode_choice = st.selectbox("Evaluation Protocol", list(available_modes.keys()))
        w8 = available_modes[mode_choice]
        variants = w8.get("test", {}).get("variants", {})
        best = variants.get("hybrid:hybrid+self") or variants.get("hybrid") or {}
        batch_v = variants.get("batch", {})
        speed_v = variants.get("speed:cooc", {})

        k1, k2, k3 = st.columns(3)
        with k1:
            kpi_box(
                "Best Hybrid HR@10",
                f"{best.get('hit_rate@10', {}).get('mean', 0):.1%}",
                f"NDCG@10 = {best.get('ndcg@10', {}).get('mean', 0):.3f}",
            )
        with k2:
            kpi_box(
                "Batch ALS HR@10",
                f"{batch_v.get('hit_rate@10', {}).get('mean', 0):.1%}",
                f"NDCG@10 = {batch_v.get('ndcg@10', {}).get('mean', 0):.3f}",
            )
        with k3:
            kpi_box(
                "Speed (sim:cooc) HR@10",
                f"{speed_v.get('hit_rate@10', {}).get('mean', 0):.1%}",
                f"NDCG@10 = {speed_v.get('ndcg@10', {}).get('mean', 0):.3f}",
            )

        rows = []
        for name, v in variants.items():
            if not isinstance(v, dict) or "hit_rate@10" not in v:
                continue
            rows.append({
                "Variant": name,
                "HR@10": v["hit_rate@10"]["mean"],
                "NDCG@10": v["ndcg@10"]["mean"],
                "HR@20": v["hit_rate@20"]["mean"],
                "NDCG@20": v["ndcg@20"]["mean"],
            })
        df_w8 = pd.DataFrame(rows).sort_values("HR@10", ascending=False)
        st.caption(
            f"Test day `{w8.get('protocol', {}).get('test_day', '-')}` · "
            "Comparing Popularity, Batch ALS, Speed (`sim:cooc` / `sim:item` / `hybrid`), and Hybrid Merge (`alpha * batch + (1 - alpha) * rt`)."
        )
        st.bar_chart(df_w8.set_index("Variant")[["HR@10", "NDCG@10"]], stack=False)
        st.dataframe(df_w8, hide_index=True, use_container_width=True)
    else:
        st.info("No Week 8 hybrid ablation files found (`docs/eval-week08-*.json`).")

with tab_batch:
    res = load("eval-week07.json")
    if res is None:
        st.info("`docs/eval-week07.json` not found (Pair 1, `evaluation/final_eval.py`).")
    else:
        p = res["protocol"]
        st.caption(
            f"Train `{p['train'][0]}` to `{p['train'][1]}`, test `{p['test'][0]}` to `{p['test'][1]}`; "
            f"ground truth = `{', '.join(p['truth_events'])}`; 95% bootstrap confidence intervals."
        )
        c1, c2 = st.columns(2)
        segment = c1.selectbox("User Segment", list(res["results"]))
        models = res["results"][segment]["all"]["models"]
        metric = c2.selectbox("Metric", list(next(iter(models.values()))))
        df = pd.DataFrame([{
            "Model": m,
            metric: v[metric]["mean"],
            "CI Low (95%)": v[metric]["low"],
            "CI High (95%)": v[metric]["high"],
        } for m, v in models.items()])
        st.bar_chart(df.set_index("Model")[[metric]])
        st.dataframe(df, hide_index=True, use_container_width=True)

with tab_load:
    rows = []
    for name, label in (("rate500", "500 req/s"), ("rate1000", "1,000 req/s")):
        res = load(f"loadtest/{name}.json")
        if res:
            total = next(r for r in res["rows"] if r["endpoint"] == "total")
            rows.append({
                "Target Rate": label,
                "Achieved (req/s)": total["rps"],
                "p50 (ms)": total["p50_ms"],
                "p95 (ms)": total["p95_ms"],
                "p99 (ms)": total["p99_ms"],
                "Failures": total["failures"],
            })
    if not rows:
        st.info("No load test files found (`docs/loadtest/`).")
    else:
        k_cols = st.columns(len(rows))
        for idx, r in enumerate(rows):
            with k_cols[idx]:
                sla = "Within <100 ms SLA" if r["p95 (ms)"] < 100 else "Above 100 ms SLA"
                kpi_box(
                    f"Load {r['Target Rate']} ({r['Achieved (req/s)']:.0f} req/s)",
                    f"p95 = {r['p95 (ms)']:.0f} ms",
                    f"p50 = {r['p50 (ms)']:.0f} ms · p99 = {r['p99 (ms)']:.0f} ms · {sla}",
                )
        df = pd.DataFrame(rows)
        st.bar_chart(df.set_index("Target Rate")[["p50 (ms)", "p95 (ms)", "p99 (ms)"]], stack=False)
        st.dataframe(df, hide_index=True, use_container_width=True)
