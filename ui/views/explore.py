"""Page 2: Trending products (1-hour sliding window) and item similarity explorer."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from ui import helpers as h
from ui import theme

st.markdown(
    '<div class="hero-header">'
    '<div>'
    '<div class="hero-eyebrow">Discovery · Speed & Batch Signals</div>'
    '<div class="hero-title">Trending & Similar Products</div>'
    '<div class="hero-sub">Explore top products over the last 1-hour event-time window (5-minute slide) and inspect item-to-item similarity graphs.</div>'
    '</div>'
    '</div>',
    unsafe_allow_html=True,
)

with st.sidebar:
    st.markdown("### Explorer Settings")
    k = st.slider("Items to Display", 4, 30, 10, step=2, key="explore_k")
    view_mode = st.radio(
        "Display Mode",
        ["Product Cards", "Technical Table"],
        index=0,
        key="explore_view_mode",
    )

jumped_pid = st.session_state.get("explore_pid")

if jumped_pid:
    tab_similar, tab_trend = st.tabs([f"Similar to #{jumped_pid}", "Trending (1h Window)"])
else:
    tab_trend, tab_similar = st.tabs(["Trending (1h Window)", "Similar Products"])

glob, glob_ms, glob_err = h.api_get("/trending", k=50)
if glob_err or not glob:
    glob = {"items": []}

with tab_trend:
    st.caption(
        "Weighted event scores (`view = 1`, `cart = 3`, `purchase = 5`) aggregated over a **1-hour sliding window** "
        "(`trend:global` / `trend:cat:*`). Categories with no recent activity automatically fall back to long-term popularity (`pop:*`)."
    )
    if glob_err:
        st.error(f"Failed to load `/trending`: {glob_err}")

    cats: dict[str, int] = {}
    for item in glob["items"]:
        if item.get("category_id"):
            pretty = theme.pretty_category(item.get("category_code"), item.get("category_id"))
            label = f"{pretty} ({item['category_id']})"
            cats.setdefault(label, int(item["category_id"]))

    col1, col2 = st.columns([2.2, 1])
    with col1:
        choice = st.selectbox("Category", ["All Categories (Global)"] + list(cats))
    with col2:
        typed = st.text_input("Or Category ID", placeholder="e.g. 2053013555631882655")
    category = int(typed) if typed.strip().isdigit() else cats.get(choice)

    if category is None:
        data, latency, err = {"items": glob["items"][:k]}, glob_ms, glob_err
    else:
        data, latency, err = h.api_get(f"/trending/{category}", k=k)

    if not err and data is not None:
        items = data["items"]
        source = items[0]["source"] if items else "-"
        st.markdown(
            f'<div class="status-strip">'
            f'<span class="status-pill ok">Results: <b>{len(items)} items</b></span>'
            f'<span class="status-pill">Source: {theme.source_badge_html(source)}</span>'
            f'<span class="status-pill">API Latency: <b>{latency:.1f} ms</b></span>'
            f'</div>',
            unsafe_allow_html=True,
        )
        if not items:
            st.info("No trending items recorded for this category in the last hour.")
        else:
            df = h.items_frame(items).rename(columns={"score": "Weighted Score"})
            chart = df.assign(
                Product=[
                    f"#{r} {b.title() if b else 'Item'} (#{p})"
                    for r, b, p in zip(df["rank"], df["brand"], df["product_id"])
                ]
            )
            st.bar_chart(chart, x="Product", y="Weighted Score", horizontal=True, sort="-Weighted Score")

            if view_mode == "Product Cards":
                score_max = max((float(i["score"]) for i in items), default=1.0) or 1.0
                for row_start in range(0, len(items), 2):
                    pair = items[row_start:row_start + 2]
                    cols = st.columns(2)
                    for idx, item in enumerate(pair):
                        rank = row_start + idx + 1
                        pid = int(item["product_id"])
                        with cols[idx]:
                            theme.render_product_card(
                                rank=rank,
                                product_id=pid,
                                brand=item.get("brand"),
                                category_code=item.get("category_code"),
                                category_id=item.get("category_id"),
                                price=item.get("price"),
                                source=item["source"],
                                score=float(item["score"]),
                                score_max=score_max,
                                score_label=f"{int(round(float(item['score'])))} pts",
                            )
                            if st.button("Explore Similar Products", key=f"tr_sim_{rank}_{pid}", use_container_width=True):
                                st.session_state.explore_pid = pid
                                st.rerun()
            else:
                st.dataframe(df, hide_index=True, use_container_width=True)

with tab_similar:
    st.caption(
        "Combines **Session Co-occurrence** (`sim:cooc`, Speed Layer) and **Item-kNN Cosine** (`sim:item`, Batch Layer). "
        "When both layers are populated, the API serves a normalized **Hybrid** ranking."
    )
    default_pid = int(jumped_pid) if jumped_pid else (int(glob["items"][0]["product_id"]) if glob.get("items") else 1005100)
    s1, s2 = st.columns([2.2, 1])
    pid = int(s1.number_input("Source Product ID", min_value=1, value=default_pid, step=1))
    if jumped_pid and s2.button("Clear Quick Selection", use_container_width=True):
        st.session_state.pop("explore_pid", None)
        st.rerun()

    data, ms, err = h.api_get(f"/similar/{pid}", k=k)
    attrs = h.product_attrs([pid]).get(pid, {})
    if attrs:
        title = theme.product_title(pid, attrs.get("brand"), attrs.get("category_code"), attrs.get("category_id"))
        price_s = theme.format_price(attrs.get("price"))
        st.markdown(
            f'<div class="kpi-card">'
            f'<div class="kpi-label">Source Product · #{pid}</div>'
            f'<div class="kpi-value" style="font-size:1.15rem;">{title}</div>'
            f'<div class="kpi-note" style="color:#475569;">Price: <b>{price_s}</b> · Raw Category: {attrs.get("category_code") or attrs.get("category_id") or "-"}</div>'
            f'</div>',
            unsafe_allow_html=True,
        )

    if err:
        st.error(f"Failed to load `/similar/{pid}`: {err}")
    elif not data or not data["items"]:
        st.info("No similar products found yet (insufficient session co-views and no batch `sim:item` entry).")
    else:
        sim_items = data["items"]
        same_cat_txt = ""
        if attrs.get("category_id"):
            cats_sim = pd.Series([i.get("category_id") for i in sim_items])
            share = (cats_sim == int(attrs["category_id"])).mean()
            same_cat_txt = f'<span class="status-pill ok">Same Category: <b>{share:.0%}</b></span>'

        st.markdown(
            f'<div class="status-strip">'
            f'<span class="status-pill">Method: <b>{data["similarity"]}</b></span>'
            f'<span class="status-pill">API Latency: <b>{ms:.1f} ms</b></span>'
            f'{same_cat_txt}'
            f'</div>',
            unsafe_allow_html=True,
        )

        if view_mode == "Product Cards":
            score_max = max((float(i["score"]) for i in sim_items), default=1.0) or 1.0
            for row_start in range(0, len(sim_items), 2):
                pair = sim_items[row_start:row_start + 2]
                cols = st.columns(2)
                for idx, item in enumerate(pair):
                    rank = row_start + idx + 1
                    spid = int(item["product_id"])
                    mapped_src = {"realtime": "sim:cooc", "batch": "sim:item", "both": "both"}.get(
                        item["source"], item["source"]
                    )
                    with cols[idx]:
                        theme.render_product_card(
                            rank=rank,
                            product_id=spid,
                            brand=item.get("brand"),
                            category_code=item.get("category_code"),
                            category_id=item.get("category_id"),
                            price=item.get("price"),
                            source=mapped_src,
                            score=float(item["score"]),
                            score_max=score_max,
                            score_label=f"sim {float(item['score']):.3f}",
                        )
                        if st.button("Explore Similar", key=f"sim_chain_{rank}_{spid}", use_container_width=True):
                            st.session_state.explore_pid = spid
                            st.rerun()
        else:
            df = h.items_frame(sim_items).rename(columns={"score": "Similarity"})
            df["source"] = df["source"].map({"realtime": "sim:cooc", "batch": "sim:item", "both": "both"}).fillna(df["source"])
            st.dataframe(df, hide_index=True, use_container_width=True)
