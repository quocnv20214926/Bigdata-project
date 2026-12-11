"""Streamlit demo of the Lambda Architecture E-Commerce Recommender.

Pages:
  1. Recommendations     interactive product cards with 1-click view/cart/purchase & live updates
  2. Trending & Similar  1-hour category trending and item similarity (sim:cooc / sim:item / hybrid)
  3. Evaluation          offline benchmarks (Speed, Ablation, Batch ALS) and Locust load test

Run locally:  streamlit run ui/app.py   (from the repository root, PYTHONPATH=.)
In Docker:    http://localhost:8501
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:                     # `streamlit run ui/app.py` from the repo root
    sys.path.insert(0, str(ROOT))

import streamlit as st  # noqa: E402
from ui import theme  # noqa: E402

st.set_page_config(
    page_title="LambdaRec · Real-Time E-Commerce Recommender",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="expanded",
)
theme.inject_css()

pages = [
    st.Page("views/recommend.py", title="Recommendations", default=True),
    st.Page("views/explore.py", title="Trending & Similar"),
    st.Page("views/evaluation.py", title="Evaluation & Benchmarks"),
]
st.navigation(pages).run()
