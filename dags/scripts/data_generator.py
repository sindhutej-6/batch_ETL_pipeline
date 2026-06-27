import os
import json
import uuid
import random
from datetime import datetime
import boto3

def generate_events(execution_date_str: str):
    """
    Generates synthetic event data and uploads to MinIO bronze layer.
    """
    print(f"Generating data for execution date: {execution_date_str}")
    # Setup S3 client
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id=os.environ.get('MINIO_ROOT_USER', 'minioadmin'),
        aws_secret_access_key=os.environ.get('MINIO_ROOT_PASSWORD', 'minioadmin')
    )

    bucket_name = 'bronze'
    file_name = f"events_{execution_date_str}.json"
    local_file_path = f"/tmp/{file_name}"
    
    event_types = ['view_item', 'add_to_cart', 'checkout', 'purchase']
    
    # 10 batches of 100k = 1M records
    num_batches = 10
    batch_size = 100_000
    
    print(f"Writing {num_batches * batch_size} records to {local_file_path}")
    with open(local_file_path, 'w') as f:
        for _ in range(num_batches):
            for _ in range(batch_size):
                # We want timestamps within the specific execution date
                # Simple logic to get a random time within that day
                hour = random.randint(0, 23)
                minute = random.randint(0, 59)
                second = random.randint(0, 59)
                timestamp = f"{execution_date_str}T{hour:02d}:{minute:02d}:{second:02d}Z"
                
                event = {
                    "event_id": str(uuid.uuid4()),
                    "timestamp": timestamp,
                    "user_id": random.randint(1, 100000),
                    "event_type": random.choice(event_types),
                    "product_id": f"PROD_{random.randint(1, 1000)}",
                    "price": round(random.uniform(5.0, 500.0), 2)
                }
                f.write(json.dumps(event) + "\n")
    
    print(f"Uploading {local_file_path} to s3://{bucket_name}/{file_name}")
    s3_client.upload_file(local_file_path, bucket_name, file_name)
    os.remove(local_file_path)
    print("Upload complete.")

if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1:
        exec_date = sys.argv[1]
    else:
        exec_date = datetime.now().strftime("%Y-%m-%d")
    generate_events(exec_date)
