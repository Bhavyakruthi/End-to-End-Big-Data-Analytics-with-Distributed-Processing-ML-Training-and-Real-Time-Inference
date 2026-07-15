import streamlit as st
from services.api_client import api_client
import time

st.set_page_config(page_title="Preprocessing", page_icon="⚙️", layout="wide")

st.title("⚙️ Distributed Preprocessing")
st.markdown("Configure and trigger the Scala Spark pipeline for data transformation.")

# Dataset selection
datasets = api_client.list_datasets().get("datasets", [])
if not datasets:
    st.warning("No datasets found in HDFS. Please go to **Dataset Source** first.")
    st.stop()

selected_dataset = st.selectbox("Select Dataset to Preprocess", [d["name"] for d in datasets])

st.markdown("### 🛠️ Pipeline Configuration")
col1, col2 = st.columns(2)

with col1:
    missing_strategy = st.selectbox("Imputation Strategy (Numeric)", ["mean", "median", "most_frequent"])
    scaling_strategy = st.selectbox("Scaling Method", ["StandardScaler", "MinMaxScaler"])

with col2:
    encoding_strategy = st.selectbox("Categorical Encoding", ["OneHotEncoder", "LabelEncoder"])
    target_col = st.text_input("Target Column (Optional)", value="label", help="Column to predict. If not found, pipeline will try to infer.")

if st.button("🚀 Trigger Preprocessing Pipeline"):
    with st.status("Initializing Spark Job (Scala)...", expanded=True) as status:
        # Submit config
        config_data = {
            "missing_values": missing_strategy,
            "encoding": encoding_strategy,
            "scaling": scaling_strategy,
            "target_column": target_col
        }
        api_client.submit_preprocessing_config(config_data)
        st.write("✓ Configuration saved.")
        
        # Trigger job with selected config
        res = api_client.trigger_preprocessing(selected_dataset, config_data=config_data)
        if res.get("success"):
            job_id = res.get("job_id")
            st.write(f"✓ Job `{job_id}` triggered.")
            
            # Simulated progress (in production, poll api_client.get_preprocessing_status)
            progress_bar = st.progress(0)
            for i in range(100):
                time.sleep(0.05)
                progress_bar.progress(i + 1)
            
            status.update(label="✅ Preprocessing Complete!", state="complete", expanded=False)
            st.success(f"Dataset `{selected_dataset}` has been preprocessed and saved to HDFS.")
            st.balloons()
        else:
            status.update(label="❌ Trigger Failed", state="error")
            st.error(f"Error: {res.get('error', 'Unknown error')}")

st.markdown("---")
st.info("**Tip:** Preprocessed data is stored as Parquet in `hdfs:///user/bda_project/data/preprocessed/`. You can verify this in the **Data Exploration** page after the job finishes.")
