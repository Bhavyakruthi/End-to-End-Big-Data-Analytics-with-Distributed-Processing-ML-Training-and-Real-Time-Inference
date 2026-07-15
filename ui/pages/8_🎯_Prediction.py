"""
Screen 8: Prediction Interface
Test trained models with single or batch predictions
"""
import streamlit as st
import sys
import os
import pandas as pd
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from services.api_client import api_client

st.set_page_config(page_title="Prediction", page_icon="🎯", layout="wide")

st.title("🎯 Model Prediction Interface")
st.markdown("Test your trained models with real-time predictions")

st.markdown("---")

# Check if we have a model
# Check if we have a model
if not st.session_state.get('model_trained'):
    # Try to verify with backend if model exists
    try:
        best_model = api_client.get_best_model()
        if best_model and best_model.get("name"):
            st.session_state['model_trained'] = True
            st.toast(f"Trained model detected: {best_model.get('name')}")
    except:
        pass

if not st.session_state.get('model_trained'):
    st.warning("⚠️ No trained model available. Please complete the training workflow first.")
    st.info("Please select **5 🤖 Training** from the sidebar to train a model.")
    st.stop()

# Tabs for different prediction modes
tab1, tab2 = st.tabs(["🔮 Single Prediction", "📊 Batch Prediction"])

with tab1:
    st.markdown("### Single Record Prediction")
    st.write("Enter feature values to get an instant prediction")
    
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.markdown("#### Input Features")
        
        # Dynamically create input fields based on feature schema
        # For demo, using 4 generic features
        features = {}
        
        col_a, col_b = st.columns(2)
        
        with col_a:
            features['feature1'] = st.number_input(
                "Feature 1",
                value=5.1,
                help="Enter numeric value for feature 1"
            )
            features['feature3'] = st.number_input(
                "Feature 3",
                value=1.4,
                help="Enter numeric value for feature 3"
            )
        
        with col_b:
            features['feature2'] = st.number_input(
                "Feature 2",
                value=3.5,
                help="Enter numeric value for feature 2"
            )
            features['feature4'] = st.number_input(
                "Feature 4",
                value=0.2,
                help="Enter numeric value for feature 4"
            )
        
        st.markdown("---")
        
        predict_button = st.button("🚀 Predict", type="primary", use_container_width=True)
    
    with col2:
        st.markdown("#### Example Inputs")
        st.json({
            "Example 1": {
                "feature1": 5.1,
                "feature2": 3.5,
                "feature3": 1.4,
                "feature4": 0.2
            },
            "Example 2": {
                "feature1": 6.7,
                "feature2": 3.1,
                "feature3": 4.7,
                "feature4": 1.5
            }
        })
    
    if predict_button:
        with st.spinner("Making prediction..."):
            try:
                response = api_client.predict_single(features)
                
                if response.get("status") == "Prediction request queued":
                    st.success("✅ Prediction request sent successfully!")
                    
                    # Mock result display
                    st.markdown("---")
                    st.markdown("### 📊 Prediction Result")
                    
                    result_col1, result_col2 = st.columns(2)
                    
                    with result_col1:
                        st.metric(
                            label="Predicted Class",
                            value="Class 0",
                            delta="High Confidence"
                        )
                    
                    with result_col2:
                        st.metric(
                            label="Confidence Score",
                            value="95.2%",
                            delta="+2.1%"
                        )
                    
                    # Probability distribution
                    st.markdown("#### Class Probabilities")
                    prob_data = pd.DataFrame({
                        'Class': ['Class 0', 'Class 1', 'Class 2'],
                        'Probability': [0.952, 0.032, 0.016]
                    })
                    
                    st.bar_chart(prob_data.set_index('Class'))
                    
                    st.info("""
                    **Note:** In production, this would:
                    1. Send data to Kafka topic `prediction_input_topic`
                    2. Spark Streaming processes with loaded model
                    3. Result published to `predictions_output_topic`
                    4. UI polls or subscribes for result
                    """)
                else:
                    st.error(f"Error: {response.get('error', 'Unknown error')}")
            
            except Exception as e:
                st.error(f"❌ Prediction failed: {str(e)}")

with tab2:
    st.markdown("### Batch Prediction")
    st.write("Upload a CSV file to get predictions for multiple records")
    
    st.info("""
    **File Format Requirements:**
    - CSV file with same features as training data
    - Column names must match (feature1, feature2, etc.)
    - No header row required if columns are in order
    """)
    
    uploaded_file = st.file_uploader(
        "Choose a CSV file",
        type=["csv"],
        help="Upload a CSV file with feature values"
    )
    
    if uploaded_file is not None:
        try:
            # Preview uploaded data
            df = pd.read_csv(uploaded_file)
            st.success(f"✅ File uploaded: {uploaded_file.name}")
            
            st.markdown("#### Data Preview")
            st.dataframe(df.head())
            
            st.write(f"**Rows:** {len(df)} | **Columns:** {len(df.columns)}")
            
            if st.button("🚀 Predict Batch", type="primary"):
                with st.spinner(f"Processing {len(df)} predictions..."):
                    # Mock batch prediction
                    st.success(f"✅ Batch prediction completed!")
                    
                    # Add mock predictions to dataframe
                    df['predicted_class'] = [0, 1, 0, 2, 1][:len(df)]
                    df['confidence'] = [0.95, 0.87, 0.92, 0.88, 0.91][:len(df)]
                    
                    st.markdown("#### Results")
                    st.dataframe(df)
                    
                    # Download button
                    csv = df.to_csv(index=False)
                    st.download_button(
                        label="📥 Download Predictions CSV",
                        data=csv,
                        file_name="predictions.csv",
                        mime="text/csv"
                    )
                    
                    # Summary statistics
                    col1, col2, col3 = st.columns(3)
                    
                    with col1:
                        st.metric("Total Predictions", len(df))
                    
                    with col2:
                        st.metric("Avg Confidence", f"{df['confidence'].mean():.2%}")
                    
                    with col3:
                        st.metric("Processing Time", "0.5s")
        
        except Exception as e:
            st.error(f"❌ Error reading file: {str(e)}")

st.markdown("---")

# Prediction history
with st.expander("📜 Recent Predictions"):
    st.write("No predictions yet")

# Sidebar
with st.sidebar:
    st.markdown("### 🎯 Active Model")
    st.info("**Model:** RandomForest\n\n**Accuracy:** 97%")
    
    st.info("Please select **7 🏆 Model Results** from the sidebar.")
    
    st.markdown("---")
    st.markdown("### ℹ️ About")
    st.caption("""
    This interface sends prediction requests to Kafka, which are processed by Spark Structured Streaming.
    
    **Flow:**
    Input → Kafka → Spark Streaming → Model → Result
    """)
