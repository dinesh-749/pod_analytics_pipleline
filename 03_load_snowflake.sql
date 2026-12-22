-- 1. Create the Database Foundation
CREATE OR REPLACE DATABASE POD_ECOMMERCE_DB;
CREATE OR REPLACE SCHEMA PUBLIC;
USE DATABASE POD_ECOMMERCE_DB;
USE SCHEMA PUBLIC;

-- 2. Build the Empty Table
CREATE OR REPLACE TABLE processed_orders (
    cart_id INT,
    user_id INT,
    cart_total FLOAT,
    product_id INT,
    product_title VARCHAR(255),
    price FLOAT,
    quantity INT
);

-- 3. Define the File Format
CREATE OR REPLACE FILE FORMAT my_parquet_format
    TYPE = 'PARQUET'
    COMPRESSION = 'AUTO';

-- 4. Build the Bridge to AWS
CREATE OR REPLACE STAGE s3_orders_stage
    URL = 's3://pod-datalake-dinesh-2026/processed/orders/'
    CREDENTIALS = (
        AWS_KEY_ID = ''
        AWS_SECRET_KEY = ''
    )
    FILE_FORMAT = my_parquet_format;

-- 5. Test the Connection
LIST @s3_orders_stage;

-- 6. Load the Data
COPY INTO processed_orders
FROM @s3_orders_stage
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- 7. View the Final Data
SELECT * FROM processed_orders LIMIT 10;