"""Global-grade CSS theme and HTML card components for the Streamlit demo."""

from __future__ import annotations

import html
import streamlit as st

CATEGORY_LABELS = {
    "electronics": "Electronics",
    "computers": "Computers",
    "appliances": "Appliances",
    "apparel": "Apparel",
    "shoes": "Footwear",
    "furniture": "Furniture",
    "auto": "Automotive",
    "accessories": "Accessories",
    "kids": "Kids",
    "sport": "Sports",
    "construction": "Tools & DIY",
    "cosmetics": "Beauty",
    "medicine": "Health",
    "stationery": "Stationery",
    "country_yard": "Home & Garden",
}

SOURCE_META = {
    "realtime": ("Real-time", "#1d4ed8", "#eff6ff", "#bfdbfe", "Short-term session intent from Speed Layer (rec:rt)"),
    "batch": ("Batch ALS", "#6d28d9", "#f5f3ff", "#ddd6fe", "Long-term affinity from nightly ALS model (rec:batch)"),
    "both": ("Hybrid", "#047857", "#ecfdf5", "#a7f3d0", "Combined Batch ALS + Real-time score"),
    "trending": ("Trending 1h", "#b45309", "#fffbeb", "#fde68a", "Top category/global items over the last hour"),
    "popular": ("Popular", "#334155", "#f8fafc", "#cbd5e1", "Long-term popularity fallback (pop:*)"),
    "sim:cooc": ("Co-occurrence", "#1d4ed8", "#eff6ff", "#bfdbfe", "Session co-occurrence similarity (Speed Layer)"),
    "sim:item": ("Item-kNN", "#6d28d9", "#f5f3ff", "#ddd6fe", "Cosine similarity over user history (Batch Layer)"),
}

EVENT_BADGE = {
    "view": ("VIEW", "#1d4ed8", "#eff6ff", "#bfdbfe"),
    "cart": ("CART", "#b45309", "#fffbeb", "#fde68a"),
    "purchase": ("BOUGHT", "#047857", "#ecfdf5", "#a7f3d0"),
}


def inject_css() -> None:
    st.markdown(
        """<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

html, body, [class*="css"] {
    font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
}
[data-testid="stMainBlockContainer"], .stMainBlockContainer, .block-container {
    padding-top: 1rem !important;
    padding-bottom: 2rem !important;
    padding-left: 1.5rem !important;
    padding-right: 1.5rem !important;
    max-width: 1440px !important;
    width: 100% !important;
}
section[data-testid="stSidebar"] {
    min-width: 245px !important;
    max-width: 270px !important;
}
/* Compact, crisp card action buttons */
[data-testid="stMainBlockContainer"] .stButton > button {
    padding: 0.28rem 0.55rem !important;
    min-height: 32px !important;
    font-size: 0.8rem !important;
    font-weight: 500 !important;
    border-radius: 7px !important;
}

/* Global masthead */
.hero-header {
    display: flex; justify-content: space-between; align-items: flex-end;
    flex-wrap: wrap; gap: 0.65rem;
    padding-bottom: 0.7rem; margin-bottom: 0.8rem;
    border-bottom: 1px solid #e2e8f0;
}
.hero-eyebrow {
    font-size: 0.72rem; font-weight: 700; letter-spacing: 0.08em;
    text-transform: uppercase; color: #4f46e5; margin-bottom: 0.18rem;
}
.hero-title {
    font-size: 1.55rem; font-weight: 700; color: #0f172a;
    letter-spacing: -0.02em; line-height: 1.2; margin: 0;
}
.hero-sub {
    font-size: 0.86rem; color: #64748b; margin-top: 0.22rem; line-height: 1.4;
}

/* Status strip */
.status-strip {
    display: flex; flex-wrap: wrap; gap: 0.45rem; align-items: center;
    background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 10px;
    padding: 0.55rem 0.85rem; margin-bottom: 1rem; font-size: 0.82rem; color: #334155;
}
.status-pill {
    display: inline-flex; align-items: center; gap: 0.35rem;
    background: #ffffff; border: 1px solid #e2e8f0; border-radius: 6px;
    padding: 0.2rem 0.6rem; font-weight: 500; white-space: nowrap;
}
.status-dot {
    width: 7px; height: 7px; border-radius: 999px; display: inline-block;
}
.status-pill.ok { border-color: #bbf7d0; background: #f0fdf4; color: #166534; }
.status-pill.warn { border-color: #fde68a; background: #fffbeb; color: #92400e; }
.status-pill.err { border-color: #fecaca; background: #fef2f2; color: #991b1b; }

/* Section headings */
.section-head {
    display: flex; justify-content: space-between; align-items: baseline;
    margin: 0.25rem 0 0.65rem 0;
}
.section-title {
    font-size: 1.05rem; font-weight: 700; color: #0f172a; letter-spacing: -0.01em;
}
.section-meta {
    font-size: 0.78rem; color: #64748b; font-weight: 500;
}

/* Product cards */
.prod-card {
    box-sizing: border-box; overflow: hidden; width: 100%;
    background: #ffffff; border: 1px solid #e2e8f0; border-radius: 12px;
    padding: 0.85rem 0.95rem 0.75rem 0.95rem; margin-bottom: 0.35rem;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    transition: border-color 0.15s ease, box-shadow 0.15s ease;
}
.prod-card:hover {
    border-color: #cbd5e1;
    box-shadow: 0 4px 12px rgba(15, 23, 42, 0.06);
}
.prod-card.is-new {
    border: 1.5px solid #10b981;
    box-shadow: 0 3px 12px rgba(16, 185, 129, 0.12);
    background: linear-gradient(180deg, #f0fdf4 0%, #ffffff 34%);
}
.card-top {
    display: flex; justify-content: space-between; align-items: center;
    gap: 0.4rem; margin-bottom: 0.45rem; flex-wrap: wrap;
}
.rank-badge {
    font-weight: 700; font-size: 0.74rem; color: #334155;
    background: #f1f5f9; border-radius: 5px; padding: 0.12rem 0.45rem;
    font-variant-numeric: tabular-nums;
}
.src-pill {
    font-size: 0.7rem; font-weight: 600; border-radius: 5px;
    padding: 0.12rem 0.48rem; white-space: nowrap; border: 1px solid transparent;
}
.new-pill {
    font-size: 0.68rem; font-weight: 700; letter-spacing: 0.04em;
    border-radius: 5px; padding: 0.12rem 0.45rem; background: #059669; color: #ffffff;
}
.delta-pill {
    font-size: 0.72rem; font-weight: 700; color: #059669; font-variant-numeric: tabular-nums;
}
.card-id {
    font-size: 0.72rem; color: #94a3b8;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
}
.card-brand {
    font-size: 0.72rem; font-weight: 600; text-transform: uppercase;
    letter-spacing: 0.05em; color: #4f46e5; margin-bottom: 0.1rem;
}
.card-title {
    font-size: 0.94rem; font-weight: 600; color: #0f172a;
    line-height: 1.3; word-break: break-word; margin-bottom: 0.15rem;
}
.card-sub {
    font-size: 0.76rem; color: #64748b; margin-bottom: 0.5rem;
    overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
}
.card-price-row {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 0.4rem; padding-top: 0.4rem; border-top: 1px solid #f1f5f9;
}
.card-price {
    font-size: 1rem; font-weight: 700; color: #0f172a;
    white-space: nowrap; font-variant-numeric: tabular-nums;
}
.score-wrap {
    display: flex; align-items: center; gap: 0.38rem;
    flex: 1 1 75px; max-width: 135px; min-width: 0;
}
.score-bar-bg {
    flex: 1; min-width: 36px; height: 5px; background: #e2e8f0;
    border-radius: 999px; overflow: hidden;
}
.score-bar-fill {
    height: 100%; border-radius: 999px;
    background: linear-gradient(90deg, #4f46e5, #0ea5e9);
}
.score-txt {
    font-size: 0.72rem; color: #475569; font-weight: 600;
    white-space: nowrap; font-variant-numeric: tabular-nums;
}

/* Quick switch cards */
.quick-card {
    box-sizing: border-box; overflow: hidden; width: 100%;
    background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px;
    padding: 0.65rem 0.75rem; margin-bottom: 0.35rem; height: 92px;
    display: flex; flex-direction: column; justify-content: space-between;
}
.quick-card .card-title {
    font-size: 0.84rem; margin-bottom: 0;
    display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden;
}

/* Activity timeline */
.timeline-item {
    display: flex; gap: 0.55rem; align-items: flex-start;
    padding: 0.52rem 0.68rem; margin-bottom: 0.42rem;
    background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px;
}
.tl-badge {
    font-size: 0.65rem; font-weight: 700; letter-spacing: 0.04em;
    border-radius: 5px; padding: 0.16rem 0.4rem; white-space: nowrap;
    flex-shrink: 0; border: 1px solid transparent; margin-top: 0.1rem;
}
.tl-body { flex: 1; min-width: 0; }
.tl-title { font-size: 0.83rem; font-weight: 600; color: #0f172a; line-height: 1.3; overflow-wrap: break-word; }
.tl-meta {
    font-size: 0.74rem; color: #64748b; margin-top: 0.1rem;
    font-variant-numeric: tabular-nums;
}

/* KPI summary cards */
.kpi-card {
    box-sizing: border-box; background: #ffffff; border: 1px solid #e2e8f0;
    border-radius: 12px; padding: 0.85rem 1rem; margin-bottom: 0.65rem; min-height: 100px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
}
.kpi-label {
    font-size: 0.72rem; color: #64748b; font-weight: 600;
    text-transform: uppercase; letter-spacing: 0.05em;
}
.kpi-value {
    font-size: 1.4rem; color: #0f172a; font-weight: 700;
    margin-top: 0.2rem; letter-spacing: -0.02em; font-variant-numeric: tabular-nums;
}
.kpi-note { font-size: 0.76rem; color: #059669; font-weight: 500; margin-top: 0.15rem; }
</style>""",
        unsafe_allow_html=True,
    )


def pretty_category(code: str | None, category_id=None) -> str:
    if code:
        parts = [p.replace("_", " ").title() for p in str(code).split(".")]
        top = CATEGORY_LABELS.get(str(code).split(".")[0].lower(), parts[0])
        if len(parts) >= 2:
            return f"{parts[-1]} · {top}"
        return top
    if category_id:
        s = str(category_id)
        return f"Category …{s[-6:]}" if len(s) > 8 else f"Category #{s}"
    return "Uncategorized"


def product_title(product_id: int, brand: str | None, category_code: str | None, category_id=None) -> str:
    cat = pretty_category(category_code, category_id)
    if brand:
        return f"{str(brand).title()} {cat.split(' · ')[0]}"
    return f"{cat} (#{product_id})"


def format_price(price) -> str:
    if price is None or price == "":
        return "N/A"
    try:
        val = float(price)
        return f"${val:,.2f}" if val > 0 else "N/A"
    except (TypeError, ValueError):
        return "N/A"


def source_badge_html(source: str) -> str:
    label, fg, bg, border, tip = SOURCE_META.get(
        source, (source, "#334155", "#f8fafc", "#cbd5e1", source)
    )
    return (
        f'<span class="src-pill" title="{html.escape(tip)}" '
        f'style="color:{fg};background:{bg};border-color:{border};">{html.escape(label)}</span>'
    )


def render_product_card(
    rank: int,
    product_id: int,
    brand: str | None,
    category_code: str | None,
    category_id,
    price,
    source: str,
    score: float,
    score_max: float = 1.0,
    score_label: str | None = None,
    is_new: bool = False,
    rank_delta: int | None = None,
) -> None:
    brand_txt = html.escape(str(brand).upper()) if brand else "UNBRANDED"
    cat_title = html.escape(pretty_category(category_code, category_id))
    cat_raw = html.escape(str(category_code) if category_code else f"category_id: {category_id or '-'}")
    price_str = html.escape(format_price(price))
    pct = 0 if score_max <= 0 else max(4, min(100, int(round(100.0 * float(score) / float(score_max))))) if score > 0 else 0
    s_txt = html.escape(score_label if score_label is not None else f"{float(score):.2f}")

    new_html = '<span class="new-pill">NEW</span>' if is_new else ""
    delta_html = ""
    if not is_new and rank_delta is not None and rank_delta > 0:
        delta_html = f'<span class="delta-pill">+{rank_delta}</span>'

    cls = "prod-card is-new" if is_new else "prod-card"
    card_html = (
        f'<div class="{cls}">'
        f'<div class="card-top">'
        f'<div style="display:flex;align-items:center;gap:0.35rem;flex-wrap:wrap;">'
        f'<span class="rank-badge">#{rank}</span>'
        f'{source_badge_html(source)}{new_html}{delta_html}'
        f'</div>'
        f'<span class="card-id">#{product_id}</span>'
        f'</div>'
        f'<div class="card-brand">{brand_txt}</div>'
        f'<div class="card-title">{cat_title}</div>'
        f'<div class="card-sub">{cat_raw}</div>'
        f'<div class="card-price-row">'
        f'<span class="card-price">{price_str}</span>'
        f'<div class="score-wrap">'
        f'<div class="score-bar-bg"><div class="score-bar-fill" style="width:{pct}%;"></div></div>'
        f'<span class="score-txt">{s_txt}</span>'
        f'</div>'
        f'</div>'
        f'</div>'
    )
    st.markdown(card_html, unsafe_allow_html=True)


def render_timeline_item(event_type: str, product_id: int, brand: str | None,
                         category_code: str | None, category_id, price, time_str: str) -> None:
    label, fg, bg, border = EVENT_BADGE.get(event_type, (event_type.upper(), "#334155", "#f8fafc", "#cbd5e1"))
    title = html.escape(product_title(product_id, brand, category_code, category_id))
    short_time = html.escape(time_str.split(" ")[-1] if " " in time_str else time_str)
    price_str = html.escape(format_price(price))
    item_html = (
        f'<div class="timeline-item">'
        f'<span class="tl-badge" style="color:{fg};background:{bg};border-color:{border};">{label}</span>'
        f'<div class="tl-body">'
        f'<div class="tl-title">{title}</div>'
        f'<div class="tl-meta">#{product_id} · {price_str} · {short_time} UTC</div>'
        f'</div>'
        f'</div>'
    )
    st.markdown(item_html, unsafe_allow_html=True)
