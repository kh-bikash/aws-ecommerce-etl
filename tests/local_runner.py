import os
import sys
import boto3
from moto import mock_s3
import shutil
import glob

# Add project root to path to import modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl.glue_job import create_spark_session, process_data
from lambdas.validation.lambda_function import lambda_handler

@mock_s3
def run_pipeline():
    print("\n" + "="*50)
    print("🚀 STARTING LOCAL PIPELINE SIMULATION")
    print("="*50 + "\n")
    
    # 1. Setup Mock S3
    print("🔹 Step 1: Initialize Mock S3 Environment")
    s3 = boto3.client('s3', region_name='us-east-1')
    bucket_name = 'my-ecommerce-bucket'
    s3.create_bucket(Bucket=bucket_name)
    print(f"   ✅ Created mock bucket: s3://{bucket_name}")
    
    # 2. Upload Raw Data
    print("\n🔹 Step 2: Upload Raw Data to Mock S3")
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    raw_data_path = os.path.join(base_dir, 'data', 'raw', 'transactions.csv')
    
    if not os.path.exists(raw_data_path):
        print(f"   ❌ Error: Raw data not found at {raw_data_path}")
        print("   Please run tests/generate_data.py first.")
        return

    s3_key_raw = 'data/raw/transactions.csv'
    s3.upload_file(raw_data_path, bucket_name, s3_key_raw)
    print(f"   ✅ Uploaded local CSV to s3://{bucket_name}/{s3_key_raw}")
    
    # 3. Run Glue Job (PySpark)
    print("\n🔹 Step 3: Run PySpark ETL Job (Simulated Glue)")
    print("   Note: Using local file paths for Spark I/O to verify transformations logic.")
    
    # Use local paths for Spark I/O
    local_input = raw_data_path
    local_output = os.path.join(base_dir, 'data', 'processed_verified')
    local_bad_records = os.path.join(base_dir, 'data', 'bad_records_verified') # NOTE: glue_job writes to parent of output/bad_records.
    
    # Adjust paths to match glue_job logic
    # glue_job: bad_records_path = os.path.join(os.path.dirname(output_path), 'bad_records')
    # If output is .../data/processed_verified, then dirname is .../data. 
    # bad_records will be .../data/bad_records
    
    # To keep things clean, let's define a specific test directory
    test_run_dir = os.path.join(base_dir, 'data', 'test_run')
    if os.path.exists(test_run_dir):
        shutil.rmtree(test_run_dir)
    os.makedirs(test_run_dir)
    
    local_job_output = os.path.join(test_run_dir, 'processed')
    # glue_job will write bad records to os.path.dirname(local_job_output)/bad_records -> test_run_dir/bad_records
    
    spark = None
    try:
        spark = create_spark_session("LocalTestApp")
        process_data(spark, local_input, local_job_output)
    except Exception as e:
        print(f"   ❌ Glue Job Failed: {e}")
        if spark: spark.stop()
        return
    finally:
        if spark: spark.stop()
    
    # 4. Verification
    print("\n🔹 Step 4: Verify ETL Output")
    
    # Valid records
    if os.path.exists(local_job_output):
        files = glob.glob(os.path.join(local_job_output, "**", "*.parquet"), recursive=True)
        count = len(files)
        print(f"   ✅ Success: Generated {count} Parquet files in {local_job_output}")
    else:
        print(f"   ❌ Failed: Output directory {local_job_output} does not exist.")
        return

    # Bad records
    local_bad_records_dir = os.path.join(test_run_dir, 'bad_records')
    if os.path.exists(local_bad_records_dir):
        files = glob.glob(os.path.join(local_bad_records_dir, "*.json"))
        print(f"   ✅ Success: Generated {len(files)} Bad Record JSON files in {local_bad_records_dir}")
        
        # 5. Run Lambda (Bad Records)
        print("\n🔹 Step 5: Trigger Lambda to Validate Bad Records")
        
        # Simulating Glue push to S3: Upload these local files to S3
        for f in files:
            fname = os.path.basename(f)
            s3_key = f'data/bad_records/{fname}'
            s3.upload_file(f, bucket_name, s3_key)
            print(f"   📤 Uploaded {fname} to s3://{bucket_name}/{s3_key}")
            
        # Trigger Lambda
        event = {
            "bucket": bucket_name,
            "prefix": "data/bad_records/"
        }
        try:
            response = lambda_handler(event, None)
            print(f"   ✅ Lambda executed successfully.")
            print(f"   Response: {response}")
        except Exception as e:
            print(f"   ❌ Lambda failed: {e}")
            
    else:
        print("   ℹ️ No bad records generated (Check input data if this is unexpected).")
        
    print("\n" + "="*50)
    print("🎉 PIPELINE SIMULATION COMPLETE")
    print("="*50)

if __name__ == "__main__":
    run_pipeline()
