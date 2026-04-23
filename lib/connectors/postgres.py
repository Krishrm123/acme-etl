"""PostgreSQL connector for ETL pipelines."""
import os
from typing import Optional
import pandas as pd
from sqlalchemy import create_engine

class PostgresConnector:
    def __init__(self, schema: str = "app"):
        self.dsn = os.environ["ACME_PG_DSN"]
        self.schema = schema
        self.engine = create_engine(self.dsn)
    
    def read_table(self, table_name: str) -> pd.DataFrame:
        return pd.read_sql_table(table_name, self.engine, schema=self.schema)
    
    def read_incremental(self, table_name: str, since: Optional[str] = None) -> pd.DataFrame:
        query = f"SELECT * FROM {self.schema}.{table_name}"
        if since:
            query += f" WHERE updated_at > '{since}'"
        return pd.read_sql(query, self.engine)
