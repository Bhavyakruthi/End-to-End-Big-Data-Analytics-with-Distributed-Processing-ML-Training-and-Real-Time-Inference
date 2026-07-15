import streamlit as st
import pandas as pd
import plotly.express as px
from services.api_client import api_client
import config

st.set_page_config(page_title="Data Exploration", page_icon="🔍", layout="wide")

st.title("🔍 Data Exploration")
st.markdown("Visualize and analyze raw data stored in HDFS.")

# Dataset selection
datasets = api_client.list_datasets().get("datasets", [])
if not datasets:
    st.warning("No datasets found in HDFS. Please go to **Dataset Source** first.")
    st.stop()

dataset_names = [d["name"] for d in datasets]
selected_dataset = st.selectbox("Select Dataset", dataset_names)

if selected_dataset:
    st.markdown(f"### 📊 Stats for `{selected_dataset}`")
    
    # Get stats
    stats_res = api_client.get_raw_data_stats(selected_dataset)
    if "error" in stats_res:
        st.error(f"Error fetching stats: {stats_res['error']}")
    else:
        col1, col2 = st.columns([1, 2])
        
        with col1:
            st.metric("Total Rows", stats_res.get("total_rows", "N/A"))
            
            # Column details table
            st.markdown("#### Schema Overview")
            schema_df = pd.DataFrame(stats_res.get("columns", []))
            st.table(schema_df[["name", "type", "nulls"]])
            
        with col2:
            # Label Distribution
            label_dist = stats_res.get("label_distribution", {})
            if label_dist:
                st.markdown("#### Target Distribution")
                dist_df = pd.DataFrame(list(label_dist.items()), columns=["Class", "Count"])
                fig = px.pie(dist_df, values="Count", names="Class", title="Label Distribution")
                st.plotly_chart(fig, use_container_width=True)

    st.markdown("---")
    st.markdown("### 📄 Raw Data Sample")
    
    sample_size = st.slider("Sample Size", 5, 100, 10)
    sample_res = api_client.get_data_sample(selected_dataset, n_rows=sample_size)
    
    if "error" in sample_res:
        st.error(f"Error fetching sample: {sample_res['error']}")
    else:
        sample_df = pd.DataFrame(sample_res.get("rows", []))
        st.dataframe(sample_df, use_container_width=True)
        
    if st.button("Refresh Data"):
        st.rerun()
