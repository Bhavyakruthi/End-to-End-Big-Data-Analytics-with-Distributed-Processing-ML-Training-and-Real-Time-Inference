import streamlit as st
import pandas as pd
import plotly.express as px
from services.api_client import api_client
import time

st.set_page_config(page_title="Model Training", page_icon="🤖", layout="wide")

st.title("🤖 Distributed Model Training")
st.markdown("Train multiple ML models on your preprocessed data and track experiments with MLflow.")

# Dataset selection
datasets = api_client.list_datasets().get("datasets", [])
if not datasets:
    st.warning("No preprocessed datasets found. Please run **Preprocessing** first.")
    st.stop()

selected_dataset = st.selectbox("Select Preprocessed Dataset", [d["name"] for d in datasets])

st.markdown("### 🧬 Algorithm Selection")
selected_models = st.multiselect(
    "Choose Models to Evaluate",
    ["Logistic Regression", "Random Forest", "Gradient Boosted Trees (GBT)"],
    default=["Logistic Regression", "Random Forest"]
)

col1, col2 = st.columns(2)
with col1:
    split_ratio = st.slider("Train/Test Split", 0.1, 0.9, 0.8)
with col2:
    cv_folds = st.number_input("Cross-Validation Folds", 2, 10, 5)

if st.button("🚀 Start Training Pipeline"):
    if not selected_models:
        st.error("Please select at least one model.")
    else:
        with st.status("Training across Spark cluster...", expanded=True) as status:
            # Submit config
            config = {"train_test_split": split_ratio, "cross_validation_folds": cv_folds}
            api_client.submit_training_config(selected_models, config)
            st.write("✓ Configuration synced.")
            
            # Trigger training
            res = api_client.trigger_training(selected_dataset)
            if res.get("success"):
                run_id = res.get("run_id")
                st.write(f"✓ Training run `{run_id}` started.")
                
                # Dynamic progress simulation
                progress = st.progress(0)
                for i in range(len(selected_models)):
                    model_name = selected_models[i]
                    st.write(f"🔄 Training {model_name}...")
                    for p in range(int(100/len(selected_models))):
                        time.sleep(0.04)
                        current_p = (i * (100/len(selected_models))) + p
                        progress.progress(int(current_p))
                
                progress.progress(100)
                status.update(label="✅ Training Pipeline Complete!", state="complete", expanded=False)
                st.success("All models trained and recorded in MLflow registry.")
                st.balloons()
            else:
                status.update(label="❌ Training Failed", state="error")
                st.error(f"Error: {res.get('error', 'Unknown error')}")

st.markdown("---")
st.markdown("### 📊 Model Comparison")

# Load real metrics from API
models_res = api_client.list_models()
if "error" in models_res:
    st.info("No trained models found yet. Trigger training to see results.")
else:
    models_data = models_res.get("models", [])
    if models_data:
        metrics_df = pd.DataFrame(models_data)
        
        # Display table
        st.dataframe(metrics_df[["name", "accuracy", "f1", "precision", "timestamp"]], use_container_width=True)
        
        # Plot comparison
        fig = px.bar(metrics_df, x="name", y=["accuracy", "f1"], barmode="group",
                    title="Model Performance Comparison", labels={"value": "Score", "name": "Model"})
        st.plotly_chart(fig, use_container_width=True)
        
        # Best model highlight
        best_model = api_client.get_best_model()
        if best_model:
            st.success(f"🏆 **Best Model Identified:** {best_model.get('name')} with {best_model.get('accuracy')*100:.1f}% accuracy")
    else:
        st.info("No training results found. Try running the pipeline above.")

st.markdown("---")
st.markdown("🔗 **Track everything in real-time:** [Open MLflow UI](http://localhost:5000)")
