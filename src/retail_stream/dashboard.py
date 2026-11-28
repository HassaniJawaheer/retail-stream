import streamlit as st

from retail_stream.business_dashboard import render_business

st.set_page_config(page_title="RetailStream", page_icon="🛒", layout="wide")
st.title("RetailStream")


@st.fragment(run_every="10s")
def dashboard():
    render_business()


dashboard()
