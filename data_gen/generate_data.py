import boto3
import json
import random
import time
from faker import Faker
from datetime import datetime, timedelta
import os

# Configuration
MINIO_ENDPOINT = "http://minio:9000"
AWS_ACCESS_KEY = "minioadmin"
AWS_SECRET_KEY = "minioadmin"
BUCKET_NAME = "raw"

fake = Faker()

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
    )

def generate_impression():
    return {
        "impression_id": fake.uuid4(),
        "user_id": fake.uuid4(),
        "ad_id": random.choice(["ad_1", "ad_2", "ad_3", "ad_4", "ad_5"]),
        "campaign_id": random.choice(["camp_A", "camp_B", "camp_C"]),
        "timestamp": (datetime.now() - timedelta(minutes=random.randint(1, 60))).isoformat(),
        "ip_address": fake.ipv4(),
        "os": random.choice(["iOS", "Android", "Windows", "MacOS"]),
        "device_type": random.choice(["Mobile", "Desktop", "Tablet"]),
    }

def generate_conversion(impression, delay_minutes=5):
    # Attribution window simulation: Conversion happens AFTER impression
    conv_time = datetime.fromisoformat(impression["timestamp"]) + timedelta(minutes=random.randint(1, delay_minutes))
    return {
        "conversion_id": fake.uuid4(),
        "user_id": impression["user_id"],
        "amount": round(random.uniform(5.0, 100.0), 2),
        "timestamp": conv_time.isoformat(),
        # In real life we might not know campaign_id, but for ground truth testing we can track it or leave it out
        # "campaign_id": impression["campaign_id"] 
    }

def generate_and_upload(num_impressions=1000, conversion_rate=0.1):
    s3 = get_s3_client()
    
    impressions = []
    conversions = []
    
    print(f"Generating {num_impressions} impressions...")
    for _ in range(num_impressions):
        imp = generate_impression()
        impressions.append(imp)
        
        # Probabilistic conversion
        if random.random() < conversion_rate:
            conversions.append(generate_conversion(imp))
            
    # Save to local files first (optional, for debugging) or upload directly
    # For this task, we upload directly as bytes
    
    batch_id = int(time.time())
    
    imp_key = f"impressions/impressions_{batch_id}.json"
    conv_key = f"conversions/conversions_{batch_id}.json"
    
    print(f"Uploading {len(impressions)} impressions to {BUCKET_NAME}/{imp_key}")
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=imp_key,
        Body=json.dumps(impressions).encode('utf-8')
    )
    
    print(f"Uploading {len(conversions)} conversions to {BUCKET_NAME}/{conv_key}")
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=conv_key,
        Body=json.dumps(conversions).encode('utf-8')
    )

if __name__ == "__main__":
    # Ensure buckets exist
    try:
        s3 = get_s3_client()
        if BUCKET_NAME not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
            s3.create_bucket(Bucket=BUCKET_NAME)
    except Exception as e:
        print(f"Warning: Could not connect to S3 or create bucket. Is MinIO running? Error: {e}")
        # Continue execution anyway to allow local testing if mocked
    
    generate_and_upload()
