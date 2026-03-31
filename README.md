# 🚀 Automated ETL Pipeline using Apache Airflow & PostgreSQL

## 📌 Project Overview

This project demonstrates an end-to-end ETL (Extract, Transform, Load) pipeline built using Apache Airflow and PostgreSQL.

The pipeline automates data ingestion from CSV files, performs data transformation using Pandas, and loads the processed data into PostgreSQL using UPSERT logic to prevent duplicates.

---

## 🔄 Workflow

1. **Extract**

   * Reads raw data from a CSV file

2. **Transform**

   * Cleans and modifies data using Pandas
   * Example: Salary increment transformation

3. **Load**

   * Inserts data into PostgreSQL
   * Uses UPSERT to handle duplicate records

---

## ⚙️ Features

* ✅ Multi-task Airflow DAG (Extract → Transform → Load)
* ✅ Automated scheduling using Airflow
* ✅ Retry mechanism for failure handling
* ✅ UPSERT logic for incremental data loading
* ✅ Clean project structure for scalability

---

## 🛠 Tech Stack

* Python
* Apache Airflow
* PostgreSQL
* Pandas
* Git & GitHub

---

## 📂 Project Structure

```
airflow-etl-project/
│
├── dags/
│   └── etl_csv_pipeline.py
│
├── data/
│   └── employees.csv
│
├── README.md
```

---

## ▶️ How to Run

1. Start Airflow:

   ```bash
   airflow standalone
   ```

2. Place DAG file inside Airflow dags folder:

   ```bash
   ~/airflow/dags/
   ```

3. Open Airflow UI:

   ```
   http://localhost:8080
   ```

4. Trigger DAG:

   * `etl_csv_pipeline`

---

## 🎯 Outcome

* Built a fully automated ETL pipeline
* Ensured data consistency using UPSERT
* Designed a scalable and production-like workflow using Airflow

---

## 🚀 Future Enhancements

* API integration to trigger pipelines dynamically
* Multi-client architecture using schema-based separation
* Cloud integration (AWS S3)

---

## 👩‍💻 Author

Priyanka K
