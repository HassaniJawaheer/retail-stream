import streamlit as st

from retail_stream.business_dashboard import render_business

st.set_page_config(page_title="Suivi des commandes et des stocks", page_icon="🛒", layout="wide")
st.title("Suivi des commandes et des stocks")

controls, refresh_button = st.columns([3, 1])
refresh = controls.selectbox(
    "Actualisation", ["Manuelle", "5 s", "10 s", "30 s", "60 s"], index=2, key="refresh"
)
refresh_button.button("Actualiser maintenant")


@st.fragment(run_every=None if refresh == "Manuelle" else int(refresh.split()[0]))
def dashboard():
    render_business()


dashboard()
