from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct, min, max
import os

# --- Configuration ---
DATA_DIR = '../data/'
OUTPUT_FILE = '../docs/Data_Profiling_Results.csv'
TABLES = [
    'lead_log.csv', 'user_referrals.csv', 'user_referral_logs.csv',
    'user_logs.csv', 'user_referral_statuses.csv',
    'referral_rewards.csv', 'paid_transac   tions.csv'
]

# --- Initialize Spark ---
spark = SparkSession.builder.appName("SimpleDataProfiler").getOrCreate()

# Create the CSV Header
output_text = "Table Name,Column Name,Type,Nulls,Distinct,Min,Max\n"

print("Starting Data Profiling...")

for file_name in TABLES:
    print(f"Processing {file_name}...")
    file_path = os.path.join(DATA_DIR, file_name)
    
    try:
        # Load data
        df = spark.read.csv(file_path, header=True, inferSchema=True)
        
        # Loop through columns
        for c in df.columns:
            # 1. Calculate Metrics
            null_count = df.filter(col(c).isNull()).count()
            distinct_count = df.select(countDistinct(c)).first()[0]
            
            # 2. Min/Max (Cast to string to avoid errors with different types)
            min_val, max_val = df.select(min(col(c).cast("string")), max(col(c).cast("string"))).first()
            
            # 3. Get Data Type
            dtype = [f.dataType.simpleString() for f in df.schema.fields if f.name == c][0]
            
            # Handle None values for string formatting
            min_str = str(min_val) if min_val is not None else ""
            max_str = str(max_val) if max_val is not None else ""
            
            # Append Row in CSV format: Table,Column,Type,Nulls,Distinct,Min,Max
            output_text += f"{file_name},{c},{dtype},{null_count},{distinct_count},{min_str},{max_str}\n"

    except Exception as e:
        print(f"Error processing {file_name}: {e}")

# --- Write Results to File ---
try:
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        f.write(output_text)
    
    full_path = os.path.abspath(OUTPUT_FILE)
    print(f"\nSuccess! CSV Report saved to: {full_path}")
    
except Exception as e:
    print(f"\nFailed to write file: {e}")

spark.stop()