# Referral Pipeline & Fraud Detection

This project develops a data pipeline using **PySpark** to process user referral data, model the referral program flow, and implement specific business logic to flag potential fraud cases. The entire application is containerized using **Docker** for reproducibility.

## Project Objective

The primary goal is to process seven disparate data sources into a unified analytical table and enrich the data by performing time zone adjustments and complex joins. The final output generates a report with the boolean column **`is_business_logic_valid`** that assesses referral integrity based on specific business rules.

## 1. Environment and Setup Instructions

This application requires **Docker** to run, as it relies on a containerized Spark environment.

### Prerequisites
* **Docker:** Required for running the containerized PySpark application.
* **Source Data:** All source CSV files must be placed in the local folder named **`data/`** at the root of this repository.

### Build the Docker Image
Navigate to the root directory of this repository (where the `Dockerfile` is located) and run the following command to build the image:

```bash
docker build -t referral-pipeline .
```

## 💻 2. Application Usage and Execution

The pipeline is executed via a `spark-submit` command within the container. The final report is exported to a local folder named `output`.

### Report Generation Command

The following command runs the pipeline and uses a **volume mount (`-v`)** to ensure the final report is saved onto your host machine, fulfilling the requirement to store the report outside the container.

1.  **Create Local Output Folder:**
    ```bash
    mkdir output
    ```
2.  **Run the Container:**
    ```bash
    docker run --name referral_run -v "$(pwd)/output":/app/output referral-pipeline
    ```

**Output:** The final report, `referral_fraud_report.csv`, will be saved in your local `./output` folder.

-----

## 📊 3. Data Flow and Processing Summary

The pipeline performs several key transformations to generate the final report:

### Data Sources

The pipeline integrates data from seven tables: <br> `user_referrals`, `user_logs`, `paid_transactions`, `referral_rewards`, `user_referral_statuses`, `user_referral_logs`, and `lead_logs`.

### Key Transformations

  * **Type Casting & Cleaning:** String columns containing malformed numbers (like 'null' or '20 days') are cleaned using regular expressions and explicitly cast to numeric types before processing.
  * **Time Zone Adjustment (UTC to Local):** All UTC timestamps are converted to local time using the relevant timezone provided by the user's `timezone_homeclub` or the transaction's `timezone_transaction`.
  * **Joins:** Multiple Left Joins are performed to link referrer details, transaction details, reward values, and referral statuses to the central `user_referrals` table.
  * **Feature Engineering:** The `referral_source_category` is determined using conditional logic (`CASE WHEN`).

### Business Logic Summary

The pipeline adds the boolean column **`is_business_logic_valid`** by checking five explicit Invalid conditions (potential fraud signals) and two explicit Valid conditions.

  * A referral is marked **TRUE (Valid)** if it meets one of the explicit valid conditions (e.g., successful with all 10 checks met, or pending with no reward value).
  * A referral is marked **FALSE (Invalid/Suspect)** if it violates any of the five invalid rules (e.g., transaction occurred before referral creation, or high reward assigned to a non-'Berhasil' status).
  * Any referral not explicitly defined as VALID is treated as **FALSE** by default to ensure stringent fraud detection.

### <p align="right">– By Gautham T.</p>
