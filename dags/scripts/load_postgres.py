import os
import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import pyarrow.parquet as pq
import io

def load_to_postgres(execution_date_str: str):
    """
    Downloads the daily aggregated parquet file and loads it into Postgres using UPSERT.
    """
    print(f"Loading data to Postgres for execution date: {execution_date_str}")
    
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id=os.environ.get('MINIO_ROOT_USER', 'minioadmin'),
        aws_secret_access_key=os.environ.get('MINIO_ROOT_PASSWORD', 'minioadmin')
    )
    
    bucket_name = 'gold'
    prefix = f'daily_business_metrics/event_date={execution_date_str}/'
    
    # List objects
    response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
    
    if 'Contents' not in response:
        print(f"No data found in gold layer for {execution_date_str}")
        return
        
    dfs = []
    for obj in response['Contents']:
        if obj['Key'].endswith('.parquet'):
            print(f"Downloading {obj['Key']}")
            # Get object
            obj_data = s3_client.get_object(Bucket=bucket_name, Key=obj['Key'])
            
            # Read parquet to pandas
            df = pd.read_parquet(io.BytesIO(obj_data['Body'].read()))
            dfs.append(df)
            
    if not dfs:
        print("No parquet files found.")
        return
        
    final_df = pd.concat(dfs)
    # The event_date is partitioned, so it might not be in the dataframe columns, we add it back
    final_df['event_date'] = execution_date_str
    
    print(final_df.head())
    
    # Connect to Postgres
    conn = psycopg2.connect(
        host='postgres',
        database=os.environ.get('POSTGRES_DB', 'airflow'),
        user=os.environ.get('POSTGRES_USER', 'airflow'),
        password=os.environ.get('POSTGRES_PASSWORD', 'airflow')
    )
    cursor = conn.cursor()
    
    # Perform UPSERT
    insert_query = """
        INSERT INTO daily_business_metrics (event_date, event_type, total_events, total_revenue, average_order_value)
        VALUES %s
        ON CONFLICT (event_date, event_type)
        DO UPDATE SET
            total_events = EXCLUDED.total_events,
            total_revenue = EXCLUDED.total_revenue,
            average_order_value = EXCLUDED.average_order_value;
    """
    
    # Convert DF to list of tuples
    records = final_df[['event_date', 'event_type', 'count', 'sum_revenue', 'avg_revenue']].values.tolist()
    
    execute_values(cursor, insert_query, records)
    conn.commit()
    cursor.close()
    conn.close()
    print("Data loaded to PostgreSQL successfully.")

if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1:
        exec_date = sys.argv[1]
    else:
        from datetime import datetime
        exec_date = datetime.now().strftime("%Y-%m-%d")
    load_to_postgres(exec_date)
