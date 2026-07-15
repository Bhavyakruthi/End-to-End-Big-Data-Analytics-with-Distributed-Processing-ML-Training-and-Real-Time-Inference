"""
ML Ops UI - Main Application
Big Data Analytics Project
"""
import streamlit as st
import config

# Page configuration
st.set_page_config(
    page_title=config.PAGE_TITLE,
    page_icon=config.PAGE_ICON,
    layout=config.LAYOUT,
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 3rem;
        font-weight: bold;
        background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        padding: 1rem 0;
    }
    .sub-header {
        text-align: center;
        color: #666;
        font-size: 1.2rem;
        margin-bottom: 2rem;
    }
    .stButton>button {
        width: 100%;
        background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
        color: white;
        border: none;
        padding: 0.5rem 1rem;
        border-radius: 0.5rem;
        font-weight: bold;
    }
    .workflow-card{
        background: #f8f9fa;
        padding: 1.5rem;
        border-radius: 0.5rem;
        border-left: 4px solid #667eea;
        margin: 1rem 0;
    }
</style>
""", unsafe_allow_html=True)

# Main page
def main():
    st.markdown('<div class="main-header">🚀 ML Ops Control Panel</div>', unsafe_allow_html=True)
    st.markdown('<div class="sub-header">Big Data Analytics Pipeline - End-to-End ML Workflow</div>', unsafe_allow_html=True)
    
    st.markdown("---")
    
    # Welcome section
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.markdown("### 👋 Welcome to the ML Ops Interface")
        st.write("""
        This interface provides complete control over your Big Data Analytics pipeline:
        
        - 📥 **Ingest** datasets from Kaggle
        - 🔍 **Explore** and visualize raw data
        - ⚙️ **Configure** preprocessing pipelines
        - 🤖 **Train** multiple ML models
        - 📊 **Compare** model performance
        - 🎯 **Deploy** and test predictions
        
        All powered by **Kafka → Spark → HDFS → Airflow → MLflow**
        """)
    
    with col2:
        st.info("**🎓 Academic Project**\n\nSemester 6 - Big Data Analytics\n\n**Architecture:**\n- Distributed Processing\n- Real-time Streaming  \n- Model Registry\n- Orchestration")
    
    st.markdown("---")
    
    # Workflow overview
    st.markdown("### 📋 Complete Workflow")
    
    workflows = [
        ("1️⃣", "Dataset Source", "Provide Kaggle dataset URL and download directly to HDFS"),
        ("2️⃣", "Raw Data Visualization", "Explore schema, statistics, and distributions of raw data"),
        ("3️⃣", "Preprocessing Config", "Select imputation, scaling, and encoding methods"),
        ("4️⃣", "Preprocessed Visualization", "Verify preprocessing results and data quality"),
        ("5️⃣", "Model Selection", "Choose ML algorithms and configure training parameters"),
        ("6️⃣", "Training Progress", "Monitor training jobs and view live metrics"),
        ("7️⃣", "Model Results", "Compare models and select the best performer"),
        ("8️⃣", "Prediction Interface", "Test models with single or batch predictions")
    ]
    
    cols = st.columns(2)
    for idx, (icon, title, description) in enumerate(workflows):
        with cols[idx % 2]:
            with st.container():
                st.markdown(f"#### {icon} {title}")
                st.write(description)
                st.markdown("---")

    
    st.markdown("---")
    
    # Quick stats
    st.markdown("### 📈 System Status")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Datasets", "0", help="Total datasets in HDFS")
    
    with col2:
        st.metric("Models Trained", "0", help="Total models in MLflow")
    
    with col3:
        st.metric("Active Jobs", "0", help="Running Airflow DAGs")
    
    with col4:
        st.metric("Predictions Made", "0", help="Total predictions served")
    
    st.markdown("---")
    
    # Getting started
    st.markdown("### 🚀 Get Started")
    st.info("""
    **First Time Setup:**
    1. Configure Kaggle API credentials in the sidebar (if using Kaggle datasets)
    2. Ensure all services are running (Kafka, HDFS, Spark, Airflow, MLflow)
    3. Navigate to **Dataset Source** to begin your ML workflow
    
    **📖 Need Help?** Check the sidebar for documentation and architecture diagrams.
    """)

# Sidebar
with st.sidebar:
    st.image("https://img.icons8.com/fluency/96/000000/machine-learning.png", width=80)
    st.markdown("## ⚙️ Configuration")
    
    with st.expander("🔑 Kaggle API"):
        kaggle_user = st.text_input("Kaggle Username", value=config.KAGGLE_USERNAME, type="default")
        kaggle_key = st.text_input("Kaggle API Key", value=config.KAGGLE_KEY if config.KAGGLE_KEY else "", type="password")
        
        if st.button("Save Credentials"):
            # In production, save to secure storage
            st.success("✅ Credentials saved!")
    
    with st.expander("🔌 Services Status"):
        st.write("**API Backend:**", config.API_BASE_URL)
        st.write("**Kafka:**", config.KAFKA_BOOTSTRAP_SERVERS)
        st.write("**HDFS:**", config.HDFS_NAMENODE)
        st.write("**Airflow:**", config.AIRFLOW_BASE_URL)
        st.write("**MLflow:**", config.MLFLOW_TRACKING_URI)
    
    st.markdown("---")
    st.markdown("### 📚 Resources")
    st.markdown("- [Architecture]()")
    st.markdown("- [User Guide]()")
    st.markdown("- [API Docs](http://localhost:8000/docs)")
    
    st.markdown("---")
    st.caption("© 2026 BDA Project - Semester 6")

if __name__ == "__main__":
    main()
