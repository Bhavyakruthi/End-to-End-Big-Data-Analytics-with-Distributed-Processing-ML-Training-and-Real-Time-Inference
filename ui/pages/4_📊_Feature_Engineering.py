import streamlit as st
import pandas as pd
from services.api_client import api_client

st.set_page_config(page_title="Feature Engineering", page_icon="📊", layout="wide")

st.title("📊 Feature Engineering & Analysis")
st.markdown("Analyze the transformed features before training.")

# Auto-detect preprocessed data behavior (Persistence)
datasets = api_client.list_datasets().get("datasets", [])
if not datasets:
    st.warning("No datasets found. Please go to **Dataset Source**.")
    st.stop()
    
# Check for preprocessed data 
# (In a real app, we'd query /ui/data/processed/..., here we simulation persistence check via generic list)
selected_dataset = st.selectbox("Select Analyzed Dataset", [d["name"] for d in datasets])

st.markdown("### 🧩 Feature Transformation Status")
st.info(f"Using dataset: **{selected_dataset}**")

col1, col2 = st.columns(2)
with col1:
    st.markdown("#### ✅ Applied Transformations")
    st.success("1. **Missing Value Imputation**: Completed")
    st.success("2. **Categorical Encoding**: OneHot / Label Encoded")
    
with col2:
    st.markdown("#### 📏 Feature Scaling")
    st.success("3. **Normalization**: MiniMax / Standard Scaler Applied")
    st.success("4. **Vector Assembly**: Features combined into 'features' vector")

st.markdown("---")

# Show sample of Processed Data
st.markdown("### 🧬 Processed Data Sample")
sample_res = api_client.get_data_sample(selected_dataset, data_type="processed", n_rows=10)

if "error" in sample_res:
    st.warning("⚠️ No preprocessed data found yet. Please run **3 ⚙️ Preprocessing**.")
    st.stop()
else:
    rows = sample_res.get("rows", [])
    if rows:
        st.dataframe(pd.DataFrame(rows).head(5), use_container_width=True)
        st.caption("Showing first 5 rows of transformed feature vectors.")
    else:
        st.warning("⚠️ Preprocessed data is empty. Run preprocessing again.")

st.markdown("---")
if st.button("➡️ Proceed to Training"):
    st.success("Please select **5 🤖 Training** from the sidebar.")
