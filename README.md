# Print-on-Demand (POD) Analytics Pipeline

## 📌 Project Overview
This project is an end-to-end data engineering and analytics pipeline designed to process e-commerce sales data for a Print-on-Demand storefront. It demonstrates the extraction of raw sales data, scalable cloud transformation, and the creation of a business intelligence dashboard to identify top-performing products and revenue metrics.

## 🛠️ Technology Stack
* **Cloud Storage:** AWS S3
* **Data Transformation:** Python, PySpark
* **Cloud Data Warehouse:** Snowflake
* **Data Visualization:** Power BI
* **Version Control:** Git & GitHub

## 🏗️ Pipeline Architecture
1. **Extraction (`01_extract_to_s3.py`):** Raw JSON sales data is extracted and securely loaded into an AWS S3 bucket.
2. **Transformation (`02_transform_pyspark.py` / `.ipynb`):** PySpark is used to clean the data, drop duplicates, and standardize formats for downstream analysis.
3. **Loading (`03_load_snowflake.sql`):** The transformed data is loaded into a Snowflake schema using a secure storage integration.
4. **Visualization:** Power BI connects directly to the Snowflake warehouse to visualize KPIs and product rankings.

## 📊 Business Intelligence Dashboard
<img width="1184" height="661" alt="image" src="https://github.com/user-attachments/assets/770bb2b6-89e2-4645-bcf9-b57f78a8cc64" />

## 💡 Key Business Insights
* Evaluated total order volume vs. total revenue generated.
* Ranked top 10 products by revenue to inform future inventory and marketing strategies.
