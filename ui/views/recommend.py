"""Page 1: Interactive real-time & hybrid recommendation storefront."""

from __future__ import annotations

import random
import streamlit as st

from ui import helpers as h
from ui import theme


def _trigger_event(user_id: int, product_id: int, event_type: str, current_items: list[dict]) -> None:
    """Publish a simulated Kafka event, wait for Spark Streaming -> Redis, then rerun."""
    st.session_state.before = {
        "user": user_id,
        "ranks": {int(item["product_id"]): idx + 1 for idx, item in enumerate(current_items)},
    }
    try:
        event = h.send_event(user_id, product_id, event_type)
    except Exception as exc:
        st.session_state.flash = ("error", f"Failed to publish event to Kafka: {exc}")
        st.rerun()
        return

    verb = {"view": "View", "cart": "Add to cart", "purchase": "Purchase"}.get(event_type, event_type)
    with st.spinner(f"Streaming '{verb}' for product #{product_id} through Kafka → Spark → Redis..."):
        seconds = h.wait_for_event(user_id, event)
    if seconds is None:
        st.session_state.flash = (
            "warning",
            f"Published event for #{product_id}, but it was not processed within 30 s. "
            "Check the `streaming` container (`docker logs streaming`).",
        )
    else:
        note = (
            " Purchased item has been filtered from recommendations (`user:bought`)."
            if event_type == "purchase"
            else " Newly surfaced items are highlighted with a NEW badge."
        )
        st.session_state.flash = (
            "success",
            f"Processed **{verb}** for product **#{product_id}** in **{seconds:.1f} s**.{note}",
        )
    st.rerun()


# ---- Sidebar: User Switcher & Display Controls --------------------------------------

if "user_id" not in st.session_state:
    labeled_init = h.sample_users_with_context(1)
    st.session_state.user_id = labeled_init[0][0] if labeled_init else 516407514

with st.sidebar:
    st.markdown("### Customer Profile")
    labeled_users = h.sample_users_with_context(10)

    b1, b2 = st.columns(2)
    if b1.button("New Visitor", use_container_width=True, help="Simulate cold-start fallback (User #1999999999)"):
        st.session_state.user_id = 1999999999
        st.session_state.pop("before", None)
        st.rerun()
    if b2.button("Shuffle User", use_container_width=True, help="Switch to another active user"):
        if labeled_users:
            others = [u for u, _ in labeled_users if u != st.session_state.user_id]
            st.session_state.user_id = random.choice(others or [u for u, _ in labeled_users])
            st.session_state.pop("before", None)
            st.rerun()

    if labeled_users:
        label_map = {lbl: uid for uid, lbl in labeled_users}
        current_label = next((lbl for uid, lbl in labeled_users if uid == st.session_state.user_id), None)
        options = ["Select an active customer..."] + list(label_map.keys())
        default_idx = options.index(current_label) if current_label in options else 0

        def _on_pick_user():
            chosen = st.session_state.get("_picked_user_label")
            if chosen in label_map:
                st.session_state.user_id = int(label_map[chosen])
                st.session_state.pop("before", None)

        st.selectbox(
            "Active Customers",
            options,
            index=default_idx,
            key="_picked_user_label",
            on_change=_on_pick_user,
        )

    st.number_input("Customer ID", min_value=1, step=1, key="user_id")
    k = st.slider("Recommendations (Top-K)", 4, 24, 10, step=2)

    st.divider()
    view_mode = st.radio(
        "Display Mode",
        ["Product Cards", "Technical Table"],
        index=0,
    )
    st.caption(
        "**Recommendation Sources**\n"
        "- **Real-time**: Session intent (`rec:rt`)\n"
        "- **Batch ALS**: Long-term model (`rec:batch`)\n"
        "- **Hybrid**: Blended Batch + Real-time\n"
        "- **Trending 1h**: Last-hour fallback\n"
        "- **Popular**: Long-term fallback"
    )
    st.caption(f"API `{h.API_URL}` · Kafka `{h.KAFKA_BOOTSTRAP}`")

user_id = int(st.session_state.user_id)

# ---- Fetch live data ----------------------------------------------------------------

status = h.stream_status()
clock = h.stream_clock()
batch_run = h.batch_last_run()
data, api_ms, api_err = h.api_get(f"/recommend/{user_id}", k=k)
items = data["items"] if (not api_err and data) else []

try:
    activity = h.recent_activity(user_id, n=12)
    redis_err = None
except Exception as exc:
    activity = None
    redis_err = str(exc)

# ---- Global Masthead & Live Status Strip --------------------------------------------

st.markdown(
    '<div class="hero-header">'
    '<div>'
    '<div class="hero-eyebrow">Lambda Architecture · Hybrid Recommender</div>'
    '<div class="hero-title">Personalized Recommendations</div>'
    '<div class="hero-sub">Trigger live user events (View, Cart, Purchase) through Kafka → Spark Structured Streaming → Redis → FastAPI and observe real-time ranking updates.</div>'
    '</div>'
    '</div>',
    unsafe_allow_html=True,
)

blocked = str(status.get("events_recovery_blocked", "0")) == "1"
stream_cls = "err" if blocked else ("ok" if status else "warn")
stream_dot = "#dc2626" if blocked else ("#16a34a" if status else "#d97706")
stream_txt = "Fail-stop Blocked" if blocked else ("Streaming Live" if status else "Awaiting Events")
clock_txt = clock.strftime("%Y-%m-%d %H:%M:%S UTC") if clock else "No events"
events_total = f"{int(status.get('events_total_rows', 0)):,}"

if data and data.get("batch_available"):
    batch_pill = '<span class="status-pill ok"><span class="status-dot" style="background:#16a34a;"></span>Batch ALS: Active</span>'
elif batch_run:
    batch_pill = f'<span class="status-pill">Batch ALS: Loaded ({batch_run[:10]}) · User unseen</span>'
else:
    batch_pill = '<span class="status-pill">Batch ALS: Standby</span>'

rt_pill = (
    '<span class="status-pill ok"><span class="status-dot" style="background:#16a34a;"></span>Real-time: Active</span>'
    if (data and data.get("realtime_available"))
    else '<span class="status-pill warn"><span class="status-dot" style="background:#d97706;"></span>Real-time: Fallback</span>'
)

st.markdown(
    f'<div class="status-strip">'
    f'<span class="status-pill {stream_cls}"><span class="status-dot" style="background:{stream_dot};"></span>{stream_txt}</span>'
    f'<span class="status-pill">Events: <b>{events_total}</b></span>'
    f'<span class="status-pill">Stream Clock: <b>{clock_txt}</b></span>'
    f'<span class="status-pill">API Latency: <b>{api_ms:.1f} ms</b></span>'
    f'{batch_pill}{rt_pill}'
    f'</div>',
    unsafe_allow_html=True,
)

flash = st.session_state.pop("flash", None)
if flash:
    getattr(st, flash[0])(flash[1])

# ---- Quick Interest-Switch Simulator ------------------------------------------------

with st.expander("Live Event Simulator — Switch Shopping Intent (1-Click)", expanded=True):
    st.caption(
        "Click **View** or **Cart** on any trending item from a different category to publish a Kafka event "
        "and watch the personalized feed pivot within seconds."
    )
    diverse = h.diverse_trending_samples(4)
    if diverse:
        cols = st.columns(len(diverse))
        for idx, prod in enumerate(diverse):
            pid = int(prod["product_id"])
            with cols[idx]:
                brand_txt = (prod.get("brand") or "Unbranded").upper()
                cat_txt = theme.pretty_category(prod.get("category_code"), prod.get("category_id"))
                price_s = theme.format_price(prod.get("price"))
                st.markdown(
                    f'<div class="quick-card">'
                    f'<div><div class="card-brand">{brand_txt}</div>'
                    f'<div class="card-title" style="font-size:0.85rem;">{cat_txt}</div></div>'
                    f'<div class="card-sub" style="margin-bottom:0;">#{pid} · <b>{price_s}</b></div>'
                    f'</div>',
                    unsafe_allow_html=True,
                )
                c_v, c_c = st.columns(2)
                if c_v.button("View", key=f"quick_v_{idx}_{pid}", use_container_width=True):
                    _trigger_event(user_id, pid, "view", items)
                if c_c.button("Cart", key=f"quick_c_{idx}_{pid}", use_container_width=True):
                    _trigger_event(user_id, pid, "cart", items)

    m1, m2, m3 = st.columns([2.2, 1.3, 1.0])
    custom_pid_str = m1.text_input(
        "Custom Product ID",
        placeholder="Enter any Product ID (e.g. 1004856)",
        label_visibility="collapsed",
    )
    custom_type = m2.selectbox(
        "Event Type",
        ["view", "cart", "purchase"],
        format_func=lambda x: {"view": "View event", "cart": "Add to cart", "purchase": "Purchase"}[x],
        label_visibility="collapsed",
    )
    custom_pid = int(custom_pid_str.strip()) if custom_pid_str.strip().isdigit() else None
    if m3.button("Send Event", type="primary", use_container_width=True, disabled=custom_pid is None):
        _trigger_event(user_id, custom_pid, custom_type, items)

# ---- Main 2-Column Storefront: Recommendations + Recent Timeline --------------------

col_rec, col_hist = st.columns([2.7, 1.3], gap="large")

with col_rec:
    mode_tag = (
        "Hybrid (Batch + Real-time)"
        if (data and data.get("batch_available") and data.get("realtime_available"))
        else ("Batch Only" if (data and data.get("batch_available"))
              else ("Real-time Session" if (data and data.get("realtime_available")) else "Trending Fallback"))
    )
    st.markdown(
        f'<div class="section-head">'
        f'<span class="section-title">Recommended for Customer #{user_id}</span>'
        f'<span class="section-meta">{mode_tag} · Top {len(items)}</span>'
        f'</div>',
        unsafe_allow_html=True,
    )
    if api_err:
        st.error(f"API request failed: {api_err}")
    elif not items:
        st.info("No recommendations available yet. Run the event replayer or trigger a live event above.")
    else:
        before = st.session_state.get("before")
        prev_ranks = before["ranks"] if (before and before.get("user") == user_id) else None

        if view_mode == "Product Cards":
            score_max = max((float(i["score"]) for i in items), default=1.0) or 1.0
            for row_start in range(0, len(items), 2):
                pair = items[row_start:row_start + 2]
                card_cols = st.columns(2)
                for c_idx, item in enumerate(pair):
                    rank = row_start + c_idx + 1
                    pid = int(item["product_id"])
                    is_new = prev_ranks is not None and pid not in prev_ranks
                    rank_delta = (prev_ranks[pid] - rank) if (prev_ranks and pid in prev_ranks) else None
                    with card_cols[c_idx]:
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
                            is_new=is_new,
                            rank_delta=rank_delta,
                        )
                        r1a, r1b = st.columns(2)
                        if r1a.button("View", key=f"rec_v_{rank}_{pid}", help="Simulate View event", use_container_width=True):
                            _trigger_event(user_id, pid, "view", items)
                        if r1b.button("Cart", key=f"rec_c_{rank}_{pid}", help="Simulate Add to Cart", use_container_width=True):
                            _trigger_event(user_id, pid, "cart", items)
                        r2a, r2b = st.columns(2)
                        if r2a.button("Buy", key=f"rec_p_{rank}_{pid}", help="Simulate Purchase (filters item from recs)", use_container_width=True):
                            _trigger_event(user_id, pid, "purchase", items)
                        if r2b.button("Similar", key=f"rec_s_{rank}_{pid}", help="Explore similar products", use_container_width=True):
                            st.session_state.explore_pid = pid
                            st.switch_page("views/explore.py")
        else:
            current = h.items_frame(items)
            if prev_ranks is not None:
                current["status"] = [
                    "NEW" if p not in prev_ranks else (f"+{prev_ranks[p] - (idx + 1)}" if prev_ranks[p] > idx + 1 else "")
                    for idx, p in enumerate(current["product_id"])
                ]
            st.dataframe(current, hide_index=True, use_container_width=True)

with col_hist:
    st.markdown(
        '<div class="section-head">'
        '<span class="section-title">Recent Activity</span>'
        '<span class="section-meta">user:recent</span>'
        '</div>',
        unsafe_allow_html=True,
    )
    if redis_err:
        st.error(f"Redis unavailable: {redis_err}")
    elif activity is None or activity.empty:
        st.info(
            "**Cold-Start Visitor**\n\n"
            "No recent events recorded in the last 24 hours. The API gracefully degrades to **1-hour Trending** products.\n\n"
            "Click **View** on any product in the simulator above to see real-time personalization kick in immediately."
        )
    else:
        st.caption(f"Latest {len(activity)} interactions in Redis")
        pids = [int(p) for p in activity["product_id"]]
        attrs = h.product_attrs(pids)
        for _, row in activity.iterrows():
            pid = int(row["product_id"])
            a = attrs.get(pid, {})
            theme.render_timeline_item(
                event_type=row["event"],
                product_id=pid,
                brand=a.get("brand"),
                category_code=a.get("category_code"),
                category_id=a.get("category_id"),
                price=a.get("price"),
                time_str=row["time (UTC)"],
            )
