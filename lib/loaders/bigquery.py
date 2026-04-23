"""BigQuery loader for ETL pipelines."""
import os
from google.cloud import bigquery

class BigQueryLoader:
    def __init__(self, dataset: str):
        self.project = os.environ.get("GCP_PROJECT", "velum-acme-demo")
        self.dataset = dataset
        self.client = bigquery.Client(project=self.project)
    
    def write_table(self, table_name: str, df, write_disposition: str = "WRITE_APPEND"):
        table_ref = f"{self.project}.{self.dataset}.{table_name}"
        job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)
        self.client.load_table_from_dataframe(df, table_ref, job_config=job_config).result()
    
    def merge_table(self, table_name: str, df, merge_key: str = "id"):
        # Simplified merge via temp table + MERGE SQL
        pass
