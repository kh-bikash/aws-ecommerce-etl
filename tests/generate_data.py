import pandas as pd
import numpy as np
from faker import Faker
import random
import os
from datetime import datetime, timedelta

# Initialize Faker
fake = Faker()
Faker.seed(42)
np.random.seed(42)

# Configuration
NUM_ROWS = 50000
# Use relative path from where the script is run (assuming run from project root or tests folder)
# We will ensure we run it from project root
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_DIR = os.path.join(BASE_DIR, 'data', 'raw')
OUTPUT_FILE = "transactions.csv"

def generate_data(num_rows):
    print(f"Generating {num_rows} rows of sample data...")
    
    # Generate base data
    data = {
        'transaction_id': [fake.uuid4() for _ in range(num_rows)],
        'customer_id': [fake.random_int(min=1000, max=9999) for _ in range(num_rows)],
        'timestamp': [fake.date_time_between(start_date='-1y', end_date='now').isoformat() for _ in range(num_rows)],
        'product_id': [fake.bothify(text='PROD-####') for _ in range(num_rows)],
        'category': [random.choice(['Electronics', 'Clothing', 'Home', 'Books', 'Beauty', 'Sports']) for _ in range(num_rows)],
        'amount': np.round(np.random.uniform(10.0, 500.0, num_rows), 2),
        'currency': ['USD'] * num_rows,
        'device_type': [random.choice(['Mobile', 'Desktop', 'Tablet']) for _ in range(num_rows)],
        'shipping_address': [fake.address().replace('\n', ', ') for _ in range(num_rows)]
    }
    
    df = pd.DataFrame(data)
    
    # Introduce dirty data (Nulls and Anomalies for cleaning)
    
    # 1. Null Transaction IDs (Critical error) - 0.1%
    df.loc[df.sample(frac=0.001).index, 'transaction_id'] = None
    
    # 2. Null Amounts (To be imputed) - 1%
    df.loc[df.sample(frac=0.01).index, 'amount'] = None
    
    # 3. Invalid Category (To be mapped to 'Unknown') - 0.5%
    df.loc[df.sample(frac=0.005).index, 'category'] = None
    
    print("Data generation complete.")
    return df

def save_data(df):
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)
        
    filepath = os.path.join(OUTPUT_DIR, OUTPUT_FILE)
    df.to_csv(filepath, index=False)
    print(f"Data saved to {filepath}")
    print(f"Shape: {df.shape}")
    print("\nSample Data:")
    print(df.head())

if __name__ == "__main__":
    df = generate_data(NUM_ROWS)
    save_data(df)
