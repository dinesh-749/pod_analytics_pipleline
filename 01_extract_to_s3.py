import os
import json
import requests
import boto3
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Configuration
# We use DummyJSON to simulate a paginated e-commerce cart endpoint
API_URL = "https://dummyjson.com/carts" 
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1") 

def fetch_ecommerce_data(url):
    """Extracts raw JSON data from the e-commerce API."""
    try:
        response = requests.get(url)
        response.raise_for_status() # Fails safely if the API returns a 4xx/5xx error
        print(f"Success: Fetched data from {url}")
        return response.json()
    
    except requests.exceptions.RequestException as e:
        print(f"API Extraction Error: {e}")
        return None

def upload_to_s3(data, bucket_name):
    """Pushes the JSON payload to an AWS S3 data lake."""
    if not data:
        print("No data extracted. Aborting S3 upload.")
        return

    # Initialize the boto3 client using environment variables
    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=AWS_REGION
    )

    # Generate a dynamic filename for partitioning (e.g., raw/orders/pod_orders_20260723_192338.json)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_key = f"raw/orders/pod_orders_{timestamp}.json"

    try:
        # Convert the Python dictionary back to a formatted JSON string
        json_payload = json.dumps(data)

        # Upload directly to the S3 bucket
        s3_client.put_object(
            Bucket=bucket_name,
            Key=file_key,
            Body=json_payload,
            ContentType='application/json'
        )
        print(f"Success: Pushed payload to s3://{bucket_name}/{file_key}")
        
    except Exception as e:
        print(f"AWS S3 Upload Error: {e}")

if __name__ == "__main__":
    print("Starting Print-on-Demand data extraction pipeline...")
    
    # Step 1: Extract
    raw_data = fetch_ecommerce_data(API_URL)
    
    # Step 2: Load to Data Lake
    if raw_data:
        upload_to_s3(raw_data, S3_BUCKET_NAME)