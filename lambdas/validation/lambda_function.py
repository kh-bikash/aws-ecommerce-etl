import json
import boto3
import os
import logging

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Initialize S3 client (will work with LocalStack/Moto if configured, or real AWS)
s3 = boto3.client('s3')

def lambda_handler(event, context):
    """
    Triggered by Step Functions after Glue Job checks 'bad_records' prefix.
    Or can be triggered by S3 'ObjectCreated'.
    
    Expected event payload from Step Functions: 
    {
        "bucket": "my-bucket",
        "prefix": "data/bad_records/"
    }
    """
    try:
        # Default bucket/prefix for local testing if not in event
        bucket = event.get('bucket', 'my-mock-bucket')
        prefix = event.get('prefix', 'data/bad_records/')
        
        logger.info(f"Checking for bad records in s3://{bucket}/{prefix}")
        
        # List objects in the bad_records path
        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        
        if 'Contents' not in response:
            logger.info("No bad records found. Data quality looks good.")
            return {
                'statusCode': 200,
                'body': json.dumps('No bad records found.')
            }
            
        bad_record_files = [obj['Key'] for obj in response['Contents'] if obj['Key'].endswith('.json')]
        total_bad_records = 0
        
        for file_key in bad_record_files:
            obj = s3.get_object(Bucket=bucket, Key=file_key)
            content = obj['Body'].read().decode('utf-8')
            
            # Spark writes JSON Lines (one JSON object per line)
            for line in content.splitlines():
                if line.strip():
                    record = json.loads(line)
                    logger.warning(f"Validation Error - Missing ID: {record}")
                    total_bad_records += 1
                    
        message = f"Found and logged {total_bad_records} bad records."
        logger.info(message)
        
        return {
            'statusCode': 200,
            'body': json.dumps(message)
        }
        
    except Exception as e:
        logger.error(f"Error processing bad records: {str(e)}")
        raise e

if __name__ == "__main__":
    # Local Test Support
    # This block allows running the lambda logic locally with mocked events
    # Users can set up Moto or a local S3 bucket to test this.
    pass
