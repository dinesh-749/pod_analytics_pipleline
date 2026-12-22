import os
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, col
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")

def process_data():
    print("Initializing PySpark...")
    # 1. Start a local Spark Session
    spark = SparkSession.builder \
        .appName("POD_Data_Transformation") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    # 2. Connect to AWS S3
    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=AWS_REGION
    )

    # 3. Download the specific JSON file from S3 by its exact name
    print("Fetching the specific raw data file from S3...")
    
    # --- PREVIOUS DYNAMIC CODE (COMMENTED OUT FOR REFERENCE) ---
    # response = s3_client.list_objects_v2(Bucket=S3_BUCKET_NAME, Prefix="raw/orders/")
    # if 'Contents' not in response:
    #     print("No raw data found in S3. Run extract_to_s3.py first.")
    #     return
    # target_file_key = sorted(response['Contents'], key=lambda x: x['LastModified'], reverse=True)[0]['Key']
    # -----------------------------------------------------------
    
    # Target the exact file generated from your extraction script
    target_file_key = "raw/orders/pod_orders_20260724_080452.json" 
    local_json_path = "temp_raw_data.json"
    
    try:
        s3_client.download_file(S3_BUCKET_NAME, target_file_key, local_json_path)
        print(f"Successfully downloaded {target_file_key}")
    except Exception as e:
        print(f"Error downloading file: {e}. Please check that the file name is exactly correct.")
        return

    # 4. Data Transformation with PySpark
    print("Flattening nested JSON and converting to Parquet...")
    
    # Read the JSON payload
    df = spark.read.json(local_json_path, multiLine=True)
    
    # We use explode() to flatten these arrays into standard rows
    exploded_carts = df.select(explode(col("carts")).alias("cart"))
    
    flattened_df = exploded_carts.select(
        col("cart.id").alias("cart_id"),
        col("cart.userId").alias("user_id"),
        col("cart.total").alias("cart_total"),
        explode(col("cart.products")).alias("product")
    )
    
    final_df = flattened_df.select(
        col("cart_id").cast("integer"),
        col("user_id").cast("integer"),
        col("cart_total").cast("double"),
        col("product.id").alias("product_id").cast("integer"),
        col("product.title").alias("product_title").cast("string"),
        col("product.price").alias("price").cast("double"),
        col("product.quantity").alias("quantity").cast("integer")
    )

    # Show a preview of the clean, structured data in the terminal
    final_df.show(5, truncate=False)

    # 5. Save locally as Parquet
    output_dir = "processed_parquet"
    final_df.write.mode("overwrite").parquet(output_dir)

    # 6. Upload Parquet back to S3
    print("Uploading compressed Parquet files back to S3...")
    for root, dirs, files in os.walk(output_dir):
        for file in files:
            if file.endswith(".parquet"):
                local_path = os.path.join(root, file)
                s3_key = f"processed/orders/{file}"
                s3_client.upload_file(local_path, S3_BUCKET_NAME, s3_key)
                print(f"Success: Uploaded {s3_key}")

    # 7. Cleanup local temp files
    os.remove(local_json_path)
    print("Pipeline transformation complete!")

if __name__ == "__main__":
    process_data()