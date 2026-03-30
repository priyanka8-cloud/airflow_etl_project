from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2
import pandas as pd
from psycopg2.extras import execute_values

# ------------------ EXTRACT ------------------
def extract():
    try:
        print("📥 Extracting data...")

        df = pd.read_csv("/home/priyanka10/airflow-etl-project/data/employees.csv")

        df.to_csv("/home/priyanka10/airflow-etl-project/data/temp.csv", index=False)

        print("✅ Extraction complete")

    except Exception as e:
        print("❌ Error in EXTRACT:", e)
        raise

# ------------------ TRANSFORM ------------------
def transform():
    try:
        print("🔄 Transforming data...")

        df = pd.read_csv("/home/priyanka10/airflow/dags/temp.csv")

        # Example transformation
        df['salary'] = df['salary'] + 5000

        df.to_csv("/home/priyanka10/airflow/dags/temp_transformed.csv", index=False)

        print("✅ Transformation complete")

    except Exception as e:
        print("❌ Error in TRANSFORM:", e)
        raise
# ------------------ LOAD ------------------
def load():
    try:
        print("📤 Loading data...")

        df = pd.read_csv("/home/priyanka10/airflow-etl-project/data/temp_transformed.csv")


        conn = psycopg2.connect(
            host="localhost",
            database="client_db",
            user="postgres",
            password="Priya10*30",
            port="5432"
        )

        cur = conn.cursor()

        data = [tuple(x) for x in df.to_numpy()]

        query = """
        INSERT INTO employees (name, salary)
        VALUES %s
        ON CONFLICT (name)
        DO UPDATE SET salary = EXCLUDED.salary;
        """

        execute_values(cur, query, data)

        conn.commit()

        print("✅ Load successful")

        cur.close()
        conn.close()

    except Exception as e:
        print("❌ Error in LOAD:", e)
        raise
default_args = {
    'owner': 'priyanka',
    'retries': 2
}
# ------------------ DAG ------------------
with DAG(
    dag_id='etl_csv_pipeline',




    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load
    )

    # Task order (VERY IMPORTANT)
    extract_task >> transform_task >> load_task







