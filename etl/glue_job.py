import sys
import os
import shutil
import platform
import glob

# Try to import pandas/pyarrow for local Windows fallback
try:
    import pandas as pd
    import pyarrow
except ImportError:
    pd = None
    pyarrow = None

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, date_format, when, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType

def create_spark_session(app_name="EcommerceETL"):
    """
    Creates a SparkSession with specific configurations to prevent
    Windows NativeIO and Hadoop file permission crashes.
    """
    
    is_windows = platform.system().lower() == "windows"
    
    builder = SparkSession.builder.appName(app_name).master("local[*]")

    if is_windows:
        # --- WINDOWS STABILITY CONFIGURATION ---
        print("⚡ Operating System: Windows - Applying stability fixes...")
        
        # 1. Driver Host Fix: Prevents networking issues on some VPNs/Networks
        builder.config("spark.driver.host", "127.0.0.1")
        builder.config("spark.driver.bindAddress", "127.0.0.1")
        
        # 2. Warehouse Dir: explicit local path to avoid permission weirdness
        warehouse_dir = os.path.join(os.getcwd(), "spark-warehouse")
        builder.config("spark.sql.warehouse.dir", f"file:///{warehouse_dir.replace(os.sep, '/')}")
        
        # 3. DISABLE NATIVE IO: The root cause of "UnsatisfiedLinkError: NativeIO$Windows.access0"
        builder.config("spark.hadoop.io.nativeio.enabled", "false")
        
        # 4. Use RawLocalFileSystem
        builder.config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        
        # 5. COMMITTER FIXES
        builder.config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        builder.config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true")
        builder.config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        
        # Disable arrow optimization for stability unless needed
        builder.config("spark.sql.execution.arrow.pyspark.enabled", "false")

    else:
        print(f"⚡ Operating System: {platform.system()} - Using standard config.")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def safe_write_data(df, output_path, format="parquet", mode="overwrite", partition_cols=None):
    """
    Safely writes data on Windows by bypassing Hadoop entirely and using Pandas/PyArrow.
    
    On Windows, Hadoop's NativeIO often crashes with UnsatisfiedLinkError.
    We collect to Pandas and write using pure Python libraries.
    """
    is_windows = platform.system().lower() == "windows"
    
    if is_windows:
        print(f"🪟 Windows Detected: Bypassing Hadoop NativeIO using Pandas/PyArrow...")
        
        if pd is None:
            print("⚠️ Warning: Pandas not installed. Attempting standard Spark write (may crash on Windows).")
            # Fallback to standard write
            is_windows = False 
        else:
            try:
                # 1. Collect to Driver (Safe for local simulation data sizes)
                pdf = df.toPandas()
                
                # 2. Clean Target
                if mode == "overwrite":
                    if os.path.exists(output_path):
                        try:
                            shutil.rmtree(output_path)
                        except OSError as e:
                            print(f"⚠️ Warning: Could not fully delete {output_path}: {e}")
                
                # 3. Write using Pandas
                os.makedirs(output_path, exist_ok=True)
                
                if format == "parquet":
                    if partition_cols:
                        # MANUAL PARTITIONING LOOP
                        # PyArrow's default partition writing has a limit on open files (1024).
                        # We manually iterate to handle high cardinality safely.
                        print(f"🔄 Manually writing partitions for: {partition_cols}")
                        
                        # Convert partition cols to string for safe path creation
                        groups = pdf.groupby(partition_cols)
                        
                        for keys, group in groups:
                            # Handle single split case (groupby returns value, not tuple)
                            if not isinstance(keys, tuple):
                                keys = (keys,)
                            
                            # Construct path: output/col1=val1/col2=val2
                            sub_path = output_path
                            for col_name, val in zip(partition_cols, keys):
                                clean_val = str(val).replace('/', '_').replace('\\', '_')
                                sub_path = os.path.join(sub_path, f"{col_name}={clean_val}")
                                
                            os.makedirs(sub_path, exist_ok=True)
                            
                            # Drop partition columns from file content (standard Spark behavior)
                            group_to_write = group.drop(columns=partition_cols)
                            
                            # Write file
                            file_name = f"part-{hash(keys) % 100000:05d}.parquet"
                            group_to_write.to_parquet(
                                os.path.join(sub_path, file_name), 
                                engine='pyarrow', 
                                index=False
                            )
                    else:
                        # No partitions, simple write
                        pdf.to_parquet(output_path, engine='pyarrow', index=False)
                    
                elif format == "json":
                    if partition_cols:
                        print("⚠️ Note: Partitioning for JSON not fully supported in local Windows simulation mode. Writing flat file.")
                    
                    # Write to a single part file to mimic Spark output structure
                    output_file = os.path.join(output_path, "part-00000.json")
                    pdf.to_json(output_file, orient='records', lines=True)
                    
                print(f"✅ Safe write (Pandas/Loop) complete: {output_path}")
                return

            except Exception as e:
                print(f"❌ Pandas write failed: {e}. Falling back to Spark write.")
                # We do NOT return here, we fall through to standard Spark write attempt
                import traceback
                traceback.print_exc()
    
    # Standard Glue/Linux behavior (or Windows fallback if Pandas failed)
    writer = df.write.mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
        
    if format == "parquet":
        writer.parquet(output_path)
    elif format == "json":
        writer.json(output_path)
    else:
        writer.save(output_path, format=format)



def process_data(spark, input_path, output_path):
    """
    Main ETL function.
    """
    print(f"🚀 Starting ETL. Reading data from {input_path}")
    
    # 1. Read Data (CSV)
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("timestamp", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("shipping_address", StringType(), True)
    ])
    
    df = spark.read.option("header", "true").schema(schema).csv(input_path)
    
    # 2. Data Cleaning & Transformation
    
    # a. Split Good and Bad Data
    bad_records_df = df.filter(col("transaction_id").isNull())
    df_clean = df.filter(col("transaction_id").isNotNull())
    
    # Write Bad Records Safe Strategy
    # Using parent/bad_records convention
    bad_records_path = os.path.join(os.path.dirname(output_path), 'bad_records')
    
    count_bad = bad_records_df.count()
    if count_bad > 0:
        print(f"⚠️ Found {count_bad} bad records. Writing to {bad_records_path}")
        safe_write_data(df=bad_records_df, output_path=bad_records_path, format="json", mode="overwrite")
    else:
        print("✨ No bad records found.")

    # b. Fill null amounts
    df_clean = df_clean.na.fill({"amount": 0.0})
    
    # c. Standardize Category
    df_clean = df_clean.na.fill({"category": "Unknown"})
    
    # d. Type Casting & Derived Columns
    df_transformed = df_clean.withColumn("event_time", col("timestamp").cast("timestamp")) \
        .withColumn("processing_time", current_timestamp()) \
        .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))
        
    # 3. Write Data (Parquet)
    print(f"💾 Writing processed data to {output_path}")
    
    safe_write_data(
        df=df_transformed, 
        output_path=output_path, 
        format="parquet", 
        mode="overwrite", 
        partition_cols=["event_date", "category"]
    )
        
    print("🏁 ETL Job Completed Successfully")

if __name__ == "__main__":
    spark = create_spark_session()
    
    if len(sys.argv) >= 3:
        input_loc = sys.argv[1]
        output_loc = sys.argv[2]
    else:
        # Default local paths for testing
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        input_loc = os.path.join(base_dir, 'data', 'raw')
        
        # If input_loc is a folder, spark reads all files. If it doesn't exist, warn.
        if not os.path.exists(input_loc):
            print(f"Warning: Input path {input_loc} does not exist. Please generate data first.")
            
        output_loc = os.path.join(base_dir, 'data', 'processed')
        
    try:
        process_data(spark, input_loc, output_loc)
    finally:
        spark.stop()
