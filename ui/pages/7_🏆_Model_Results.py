import streamlit as st
import pandas as pd
import plotly.express as px
from services.api_client import api_client

st.set_page_config(page_title="Model Results", page_icon="🏆", layout="wide")

st.title("🏆 Model Training Results")
st.markdown("Compare performance metrics of all trained models.")

# Auto-detect models (Persistence)
models_res = api_client.list_models()
if "error" in models_res or not models_res.get("models"):
    st.warning("⚠️ No training results found. Please run **5 🤖 Training** first.")
    st.stop()

models_data = models_res.get("models", [])
st.session_state['model_trained'] = True

# Display Best Model
best_model = api_client.get_best_model() # This now uses the robust data_helper
if best_model:
    st.markdown("### 🥇 Best Performing Model")
    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric("Model Name", best_model.get("name"))
    with col2:
        st.metric("Best Score (F1)", f"{best_model.get('accuracy', 0):.4f}")
    with col3:
        st.success("Selected for Prediction")

st.markdown("---")

# Metrics Table
st.markdown("### 📊 Performance Leaderboard")
metrics_df = pd.DataFrame(models_data)

# Reorder columns if they exist
cols = ["name", "accuracy", "f1", "precision", "recall", "timestamp"]
existing_cols = [c for c in cols if c in metrics_df.columns]
st.dataframe(metrics_df[existing_cols], use_container_width=True)

# Comparisons
c1, c2 = st.columns(2)
with c1:
    fig_acc = px.bar(metrics_df, x="name", y="accuracy", title="Accuracy Comparison", color="name")
    st.plotly_chart(fig_acc, use_container_width=True)

with c2:
    fig_f1 = px.bar(metrics_df, x="name", y="f1", title="F1-Score Comparison", color="name")
    st.plotly_chart(fig_f1, use_container_width=True)

st.markdown("---")
if st.button("➡️ Proceed to Prediction"):
    st.success("Please select **8 🎯 Prediction** from the sidebar.")
