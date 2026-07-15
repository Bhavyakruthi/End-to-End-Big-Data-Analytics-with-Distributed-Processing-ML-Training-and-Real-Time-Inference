"""
API Client Service
Handles all communication with the FastAPI backend
"""
import requests
from typing import Dict, Any, Optional
import config

class APIClient:
    def __init__(self, base_url: str = None):
        self.base_url = base_url or config.API_BASE_URL
    
    def _make_request(self, method: str, endpoint: str, **kwargs) -> Dict[str, Any]:
        """Make HTTP request to API"""
        url = f"{self.base_url}{endpoint}"
        try:
            response = requests.request(method, url, **kwargs)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            return {"error": str(e), "success": False}
    
    # Dataset Management
    def download_kaggle_dataset(self, dataset_url: str) -> Dict[str, Any]:
        """Trigger Kaggle dataset download"""
        return self._make_request("POST", "/ui/dataset/kaggle", 
                                 json={"dataset_url": dataset_url})
    
    def get_dataset_info(self, dataset_name: str) -> Dict[str, Any]:
        """Get information about a dataset"""
        return self._make_request("GET", f"/ui/dataset/{dataset_name}/info")
    
    def list_datasets(self) -> Dict[str, Any]:
        """List all available datasets"""
        return self._make_request("GET", "/ui/datasets")
    
    def upload_file(self, file_obj) -> Dict[str, Any]:
        """Upload a CSV file to the backend"""
        # Reset file pointer to beginning
        file_obj.seek(0)
        files = {'file': (file_obj.name, file_obj, 'text/csv')}
        # Note: requests will auto-add multipart header when files is passed
        return self._make_request("POST", "/upload/csv", files=files)

    # Data Exploration
    def get_raw_data_stats(self, dataset_name: str, sample_size: int =1000) -> Dict[str, Any]:
        """Get statistics for raw data"""
        return self._make_request("GET", f"/ui/data/raw/{dataset_name}/stats",
                                 params={"sample_size": sample_size})
    
    def get_data_sample(self, dataset_name: str, data_type: str = "raw", n_rows: int = 100) -> Dict[str, Any]:
        """Get sample rows from dataset"""
        return self._make_request("GET", f"/ui/data/{data_type}/{dataset_name}/sample",
                                 params={"n_rows": n_rows})
    
    # Preprocessing
    def submit_preprocessing_config(self, config_data: Dict[str, Any]) -> Dict[str, Any]:
        """Submit preprocessing configuration"""
        return self._make_request("POST", "/ui/preprocessing/configure",
                                 json=config_data)
    
    def trigger_preprocessing(self, dataset_name: str, config_data: Dict[str, Any] = None) -> Dict[str, Any]:
        """Trigger preprocessing job"""
        return self._make_request("POST", f"/ui/preprocessing/trigger/{dataset_name}",
                                 json=config_data)
    
    def get_preprocessing_status(self, job_id: str) -> Dict[str, Any]:
        """Get preprocessing job status"""
        return self._make_request("GET", f"/ui/preprocessing/status/{job_id}")
    
    # Training
    def submit_training_config(self, models: list, config: Dict[str, Any]) -> Dict[str, Any]:
        """Submit training configuration"""
        return self._make_request("POST", "/ui/training/configure",
                                 json={"models": models, "config": config})
    
    def trigger_training(self, dataset_name: str) -> Dict[str, Any]:
        """Trigger training pipeline"""
        return self._make_request("POST", f"/ui/training/trigger/{dataset_name}")
    
    def get_training_status(self, run_id: str) -> Dict[str, Any]:
        """Get training status"""
        return self._make_request("GET", f"/ui/training/status/{run_id}")
    
    # Models
    def list_models(self) -> Dict[str, Any]:
        """List all trained models"""
        return self._make_request("GET", "/ui/models")
    
    def get_model_metrics(self, model_name: str) -> Dict[str, Any]:
        """Get metrics for a specific model"""
        return self._make_request("GET", f"/ui/models/{model_name}/metrics")
    
    def get_best_model(self) -> Dict[str, Any]:
        """Get the best performing model"""
        return self._make_request("GET", "/ui/models/best")
    
    # Predictions
    def predict_single(self, features: Dict[str, float]) -> Dict[str, Any]:
        """Make a single prediction"""
        return self._make_request("POST", "/predict/json",
                                 json={"data": features})
    
    def predict_batch(self, data_file: str) -> Dict[str, Any]:
        """Make batch predictions"""
        # This would upload a file
        pass
    
    # Validation
    def get_validation_report(self, timestamp: str = "latest") -> Dict[str, Any]:
        """Get validation report"""
        return self._make_request("GET", f"/ui/validation/report/{timestamp}")
    
    def list_validation_reports(self) -> Dict[str, Any]:
        """List all validation reports"""
        return self._make_request("GET", "/ui/validation/reports")

# Singleton instance
api_client = APIClient()
