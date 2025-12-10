# %%
import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

# %%
# Initialize Spark
spark = SparkSession.builder.appName("ReferralPipeline").getOrCreate()

# %%
# Load Data
df_referrals = spark.read.csv('/app/data/user_referrals.csv', header=True, inferSchema=True)
df_referral_logs = spark.read.csv('/app/data/user_referral_logs.csv', header=True, inferSchema=True)
df_user_logs = spark.read.csv('/app/data/user_logs.csv', header=True, inferSchema=True)
df_statuses = spark.read.csv('/app/data/user_referral_statuses.csv', header=True, inferSchema=True)
df_rewards = spark.read.csv('/app/data/referral_rewards.csv', header=True, inferSchema=True)
df_transactions = spark.read.csv('/app/data/paid_transactions.csv', header=True, inferSchema=True)
df_leads = spark.read.csv('/app/data/lead_log.csv', header=True, inferSchema=True)

# %% [markdown]
# ### Data Cleaning

# %%
# Fix referral_reward_id: convert "null" strings to actual nulls and cast to long
df_referrals = df_referrals.withColumn(
    "referral_reward_id",
    F.when(
        F.lower(F.col("referral_reward_id")) == "null", 
        F.lit(None)
    ).otherwise(F.col("referral_reward_id"))
    .cast("long")
)

# %%
# Remove duplicates from source tables to prevent cartesian products
df_user_logs = df_user_logs.dropDuplicates(["user_id"])
df_statuses = df_statuses.dropDuplicates(["id"])
df_rewards = df_rewards.dropDuplicates(["id"])
df_transactions = df_transactions.dropDuplicates(["transaction_id"])
df_leads = df_leads.dropDuplicates(["lead_id"])
df_referral_logs = df_referral_logs.dropDuplicates(["user_referral_id"])

# %%
# Join with Referrer Info to get referrer details
df_with_referrer = df_referrals.join(
    df_user_logs,
    df_referrals.referrer_id == df_user_logs.user_id,
    'left'
).select(
    df_referrals["*"], 
    F.col("name").alias("referrer_name"),
    F.col("phone_number").alias("referrer_phone_number"),
    F.col("timezone_homeclub").alias("referrer_timezone"),
    F.col("homeclub"), 
    F.col("membership_expired_date"),
    F.col("is_deleted")
)

# %%
# Convert referral_at to local time
df_with_referrer = df_with_referrer.withColumn(
    "referral_at_local",
    F.from_utc_timestamp(F.col("referral_at"), F.col("referrer_timezone"))
)

# %%
df_with_referrer.show(5)

# %%
# Join with Status to get referral status description
df_with_status = df_with_referrer.join(
    df_statuses,
    df_with_referrer.user_referral_status_id == df_statuses.id,
    'left'
).select(
    df_with_referrer["*"],
    F.col("description").alias("referral_status")
)

# %%
# join with referral logs to get reward info
df_with_logs = df_with_status.join(
    df_referral_logs,
    df_with_status.referral_id == df_referral_logs.user_referral_id,
    'left'
).select(
    df_with_status["*"],
    F.col("is_reward_granted").alias("reward_granted_flag"),
    F.col("created_at").alias("reward_granted_at")
)

# %%
# Join with Transactions to get transaction details
df_with_txn = df_with_logs.join(
    df_transactions,
    df_with_logs.transaction_id == df_transactions.transaction_id,
    'left'
).select(
    df_with_logs["*"],
    F.col("transaction_status"),
    F.col("transaction_at"),
    F.col("transaction_location"),
    F.col("timezone_transaction"),
    F.col("transaction_type")
)

# %%
# Convert transaction_at to local time
df_with_txn = df_with_txn.withColumn(
    "transaction_at_local",
    F.from_utc_timestamp(F.col("transaction_at"), F.col("timezone_transaction"))
)

# %%
# Join with Leads for source categorization
df_with_leads = df_with_txn.join(
    df_leads,
    df_with_txn.referee_id == df_leads.lead_id,
    'left'
).select(
    df_with_txn["*"], 
    F.col("source_category").alias("lead_source_category")
)

# %%
# Determine referral_source_category
df_with_leads = df_with_leads.withColumn(
    "referral_source_category",
    F.when(
        F.col("referral_source") == "User Sign Up", F.lit("Online")
    ).when(
        F.col("referral_source") == "Draft Transaction", F.lit("Offline")
    ).when(
        F.col("referral_source") == "Lead", F.col("lead_source_category")
    ).otherwise(F.lit("Other"))
)

# %%
# Finally, Join with Rewards to get reward details
df_final = df_with_leads.join(
    df_rewards,
    df_with_leads.referral_reward_id == df_rewards.id,
    'left'
).select(
    df_with_leads["*"],
    F.col("reward_value"),
    F.col("reward_type")
)

# %%
# InitCap to names (except club names)
df_final = df_final.withColumn(
    "referrer_name", F.initcap(F.col("referrer_name"))
).withColumn(
    "referee_name", F.initcap(F.col("referee_name"))
)

# %%
# Process Reward Value: Clean and convert to integer
df_final = df_final.withColumn(
    "reward_value",
    F.regexp_replace(F.col("reward_value"), "[^0-9]", "")
).withColumn(
    "reward_value",
    F.when(F.col("reward_value") == "", F.lit(None)).otherwise(F.col("reward_value"))
).withColumn(
    "reward_value",
    F.col("reward_value").cast("long")
).withColumn(
    "reward_value",
    F.coalesce(F.col("reward_value"), F.lit(0))
)

# %%
# Handling Null: Remove rows where referral_id is null
df_final = df_final.filter(F.col("referral_id").isNotNull())

# Ensure no duplicates
df_final = df_final.dropDuplicates(["referral_id"])

# %%
df_final.show(5)

# %% [markdown]
# ### Business Logic

# %%
valid_condition_1 = (
    (F.col("reward_value") > 0) &
    (F.col("referral_status") == "Berhasil") &
    (F.col("transaction_id").isNotNull()) &
    (F.lower(F.col("transaction_status")) == "paid") &
    (F.lower(F.col("transaction_type")) == "new") &
    (F.col("transaction_at_local") > F.col("referral_at_local")) &
    (F.month(F.col("transaction_at_local")) == F.month(F.col("referral_at_local"))) &
    (F.year(F.col("transaction_at_local")) == F.year(F.col("referral_at_local"))) &
    (F.to_date(F.col("membership_expired_date")) >= F.current_date()) & 
    (F.col("is_deleted") == False) &
    (F.col("reward_granted_flag") == True)
)

# %%
valid_condition_2 = (
    (F.col("referral_status").isin("Menunggu", "Tidak Berhasil")) &
    (F.col("reward_value") <= 0)
)

# %%
invalid_condition_1 = (
    (F.col("reward_value") > 0) &
    (F.col("referral_status") != "Berhasil")
)

# %%
invalid_condition_2 = (
    (F.col("reward_value") > 0) &
    (F.col("transaction_id").isNull())
)

# %%
invalid_condition_3 = (
    (F.col("reward_value") <= 0) &
    (F.col("transaction_id").isNotNull()) &
    (F.lower(F.col("transaction_status")) == "paid") &
    (F.col("transaction_at_local").isNotNull()) &
    (F.col("transaction_at_local") > F.col("referral_at_local"))
)

# %%
invalid_condition_4 = (
    (F.col("referral_status") == "Berhasil") &
    (F.col("reward_value") <= 0)
)

# %%
invalid_condition_5 = (
    (F.col("transaction_at_local").isNotNull()) & 
    (F.col("transaction_at_local") < F.col("referral_at_local"))
)

# %%
# Applying the business logic validation
df_final = df_final.withColumn(
    "is_business_logic_valid",
    F.when(
        valid_condition_1 | valid_condition_2, 
        F.lit(True) 
    ).when(
        invalid_condition_1 | invalid_condition_2 | invalid_condition_3 | 
        invalid_condition_4 | invalid_condition_5,
        F.lit(False) 
    ).otherwise(
        F.lit(False) 
    )
)

# %% [markdown]
# ### Output

# %%
# Sort by referral_at_local
df_sorted = df_final.orderBy("referral_at_local")

# Create sequential ID for referral_details_id
df_report = df_sorted.withColumn("temp_id", F.monotonically_increasing_id())
df_report = df_report.withColumn(
    "referral_details_id",
    F.row_number().over(Window.orderBy("temp_id"))
).drop("temp_id")

# Select final columns for the report
df_report_final = df_report.select(
    F.col("referral_details_id").cast("integer"),
    F.col("referral_id"),
    F.col("referral_source"),
    F.col("referral_source_category"),
    F.col("referral_at_local").alias("referral_at"),
    F.col("referrer_id"),
    F.col("referrer_name"),
    F.col("referrer_phone_number"),
    F.col("homeclub").alias("referrer_homeclub"),
    F.col("referee_id"),
    F.col("referee_name"),
    F.col("referee_phone"),
    F.col("referral_status"),
    F.col("reward_value").alias("num_reward_days").cast("integer"),
    F.col("transaction_id"),
    F.col("transaction_status"),
    F.col("transaction_at_local").alias("transaction_at"),
    F.col("transaction_location"),
    F.col("transaction_type"),
    F.col("updated_at"),
    F.col("reward_granted_at"),
    F.col("is_business_logic_valid").cast("boolean")
)

# Generate and save the report in CSV format
df_report_final.coalesce(1).write.csv(
    "/app/output/referral_fraud_report.csv", 
    mode="overwrite", 
    header=True
)

# Stop Spark session
spark.stop()