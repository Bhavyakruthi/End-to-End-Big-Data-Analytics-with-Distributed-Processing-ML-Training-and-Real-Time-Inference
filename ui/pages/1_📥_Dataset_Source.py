"""
Screen 1: Dataset Source Selection
Download datasets from Kaggle to HDFS
"""
import streamlit as st
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from services.api_client import api_client
import config

st.set_page_config(page_title="Dataset Source", page_icon="📥", layout="wide")

st.title("📥 Dataset Source Selection")
st.markdown("Download datasets from Kaggle directly to HDFS for distributed processing")

st.markdown("---")

# Auto-detect existing datasets
if not st.session_state.get('dataset_downloaded'):
    try:
        res = api_client.list_datasets()
        datasets = res.get("datasets", [])
        if datasets:
            # We found data in HDFS!
            ds = datasets[0]
            st.session_state['dataset_downloaded'] = True
            # Try to get a meaningful name
            st.session_state['current_dataset'] = ds.get("name", "active_dataset")
            st.toast(f"Found existing dataset: {ds.get('name')}")
    except Exception as e:
        pass

# Tabs for different sources
tab1, tab2 = st.tabs(["🔗 Kaggle Dataset", "📁 Upload File"])

with tab1:
    st.markdown("### Kaggle Dataset Download")
    
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.info("""
        **How to use:**
        1. Go to [Kaggle.com](https://www.kaggle.com/datasets)
        2. Find your dataset
        3. Copy the dataset URL or identifier
        4. Paste it below
        
        **Example:** `https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud`  
        **Or:** `mlg-ulb/creditcardfraud`
        """)
        
        dataset_url = st.text_input(
            "Kaggle Dataset URL or Identifier",
            placeholder="mlg-ulb/creditcardfraud or full URL",
            help="Enter the Kaggle dataset URL or just the username/dataset-name part"
        )
        
        col_a, col_b = st.columns(2)
        
        with col_a:
            download_clicked = st.button("🚀 Download to HDFS", type="primary", use_container_width=True)
    
        with col_b:
            if st.button("🔍 Preview Dataset Info", use_container_width=True):
                if dataset_url:
                    with st.spinner("Fetching dataset info from Kaggle..."):
                        st.info("This would show dataset metadata from Kaggle API")
                else:
                    st.warning("Please enter a dataset URL first")
    
    with col2:
        st.markdown("### 📊 Popular Datasets")
        popular_datasets = [
            ("Credit Card Fraud", "mlg-ulb/creditcardfraud"),
            ("Iris Dataset", "uciml/iris"),
            ("Titanic", "c/titanic"),
            ("Wine Quality", "uciml/red-wine-quality-cortez-et-al-2009")
        ]
        
        for name, identifier in popular_datasets:
            if st.button(f"📌 {name}", key=identifier, use_container_width=True):
                st.session_state['selected_dataset'] = identifier
                st.rerun()
    
    # Download logic
    if download_clicked and dataset_url:
        # Extract dataset identifier
        if "kaggle.com/datasets/" in dataset_url:
            dataset_id = dataset_url.split("kaggle.com/datasets/")[1].strip("/")
        else:
            dataset_id = dataset_url.strip("/")
        
        st.markdown("---")
        st.markdown(f"### 📥 Downloading `{dataset_id}`")
        
        progress_bar = st.progress(0)
        status_text = st.empty()
        
        # Step 1: Initialize
        status_text.text("🔄 Initializing Kaggle API...")
        progress_bar.progress(20)
        
        # Step 2: Download
        status_text.text("⬇️ Downloading from Kaggle...")
        progress_bar.progress(40)
        
        try:
            # Call backend API
            response = api_client.download_kaggle_dataset(dataset_id)
            
            if response.get("success"):
                # Step 3: Upload to HDFS
                status_text.text("☁️ Uploading to HDFS...")
                progress_bar.progress(70)
                
                # Step 4: Complete
                status_text.text("✅ Complete!")
                progress_bar.progress(100)
                
                st.success(f"""
                **✅ Dataset downloaded successfully!**
                
                - **Dataset:** `{dataset_id}`
                - **Location:** `{response.get('location', config.HDFS_BASE_PATH + '/data/raw/')}`
                - **Files Processed:** {response.get('files_processed', 1)}
                - **Total Rows:** {response.get('total_rows', 'Unknown')}
                - **Method:** {response.get('method', 'Direct HDFS')}
                
                ℹ️ Downloaded inside Docker container, written directly to HDFS.  
                💻 Your local machine remains clean!
                """)
                
                # Store in session state
                st.session_state['current_dataset'] = dataset_id
                st.session_state['dataset_downloaded'] = True
                
                # Next step button
                if st.button("➡️ Proceed to Data Visualization"):
                    st.success("✅ Download complete! Please proceed to **2 🔍 Data Exploration** in the sidebar.")
            
            else:
                progress_bar.progress(0)
                st.error(f"❌ Download failed: {response.get('error', 'Unknown error')}")
                
                st.warning("""
                **Troubleshooting:**
                - Ensure Kaggle API credentials are configured
                - Check if the dataset identifier is correct
                - Verify HDFS is running and accessible
                """)
        
        except Exception as e:
            progress_bar.progress(0)
            st.error(f"❌ Error: {str(e)}")

with tab2:
    st.markdown("### 📁 Upload Local File")
    st.info("Upload a CSV file from your local machine to HDFS")
    
    upload_file = st.file_uploader(
        "Choose a CSV file",
        type=["csv"],
        help="Select a CSV file to upload to the pipeline"
    )
    
    if upload_file is not None:
        st.success(f"✅ File selected: {uploaded_file.name}")
        
        if st.button("📤 Upload to HDFS", type="primary"):
            with st.spinner("Uploading to HDFS..."):
                try:
                    res = api_client.upload_file(uploaded_file)
                    st.success(f"✅ Upload successful! ID: `{res.get('dataset_id')}`")
                    st.session_state['current_dataset'] = res.get('dataset_id')
                    st.session_state['dataset_downloaded'] = True
                except Exception as e:
                    st.error(f"❌ Upload failed: {e}")

st.markdown("---")

# Show current dataset status
if st.session_state.get('dataset_downloaded'):
    st.success(f"✅ **Active Dataset:** `{st.session_state.get('current_dataset', 'Unknown')}`")
    st.success("✅ Dataset ready! Please select **2 🔍 Data Exploration** from the sidebar to visualize it.")
else:
    st.info("👆 Download or upload a dataset to begin the ML workflow")

# Sidebar - Recent datasets
with st.sidebar:
    st.markdown("### 📚 Recent Datasets")
    # Query backend for real status
    try:
        res = api_client.list_datasets()
        datasets = res.get("datasets", [])
        if datasets:
            for ds in datasets:
                if st.button(f"✅ {ds['name']}", key=f"sidebar_btn_{ds['name']}"):
                    st.session_state['dataset_downloaded'] = True
                    st.session_state['current_dataset'] = ds['name']
                    st.rerun()
                st.caption(f"Status: {ds['status']}")
        else:
            st.caption("_(No datasets yet)_")
    except:
        st.caption("_(Backend unavailable)_")
    
    st.markdown("---")
    st.markdown("### ℹ️ About")
    st.caption("""
    This interface downloads datasets from Kaggle and stores them in HDFS.
    
    **New Architecture:**
    1. Download inside Docker container
    2. Write directly to HDFS
    3. Zero local machine storage
    
    **Benefits:**
    - Container isolation
    - No temp files on your machine
    - Direct distributed storage
    """)
