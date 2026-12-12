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
from common import local_accounts  # noqa: E402

st.set_page_config(
    page_title="LambdaRec · Real-Time E-Commerce Recommender",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="expanded",
)
theme.inject_css()

local_accounts.init_db()
ticket = st.query_params.get("ticket")
if ticket and "admin" not in st.session_state:
    admin = local_accounts.consume_admin_ticket(str(ticket))
    if admin:
        st.session_state.admin = admin["username"]
    st.query_params.clear()

if "admin" not in st.session_state:
    st.title("LambdaRec · Admin dashboard")
    st.caption("Sign in as admin to view recommendations, analytics and evaluation.")
    with st.form("admin-login"):
        username = st.text_input("Username")
        password = st.text_input("Password", type="password")
        submitted = st.form_submit_button("Sign in")
    if submitted:
        account = local_accounts.authenticate(username, password)
        if account and account["role"] == "admin":
            st.session_state.admin = account["username"]
            st.rerun()
        st.error("Invalid admin credentials.")
    st.stop()

with st.sidebar:
    st.caption(f"Admin: {st.session_state.admin}")
    if st.button("Sign out", key="admin-signout"):
        st.session_state.pop("admin", None)
        st.rerun()

pages = [
    st.Page("views/recommend.py", title="Recommendations", default=True),
    st.Page("views/explore.py", title="Trending & Similar"),
    st.Page("views/evaluation.py", title="Evaluation & Benchmarks"),
]
st.navigation(pages).run()
