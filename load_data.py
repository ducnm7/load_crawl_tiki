import pandas as pd
import psycopg2
import glob
from config import load_config
import io
import os

def create_table(columns):
    """ Create tables in the PostgreSQL database"""
    command = f"""CREATE TABLE IF NOT EXISTS tiki_products (
    {", ".join(columns)}
    )
    ;
    """ 
    try:
        config = load_config()
        with psycopg2.connect(**config) as conn:
            with conn.cursor() as cur:
                cur.execute(command)
                cur.execute("SHOW client_encoding;")
                print("Client encoding:", cur.fetchone())
                print("Table created successfully")
    except (Exception, psycopg2.DatabaseError) as error:
        print(error)
    

def take_schema():
    """ Take the schema of the dataframe and convert it to SQL format"""
    columns = []
    df_json_00 = safe_read_json("D:/crawl_tiki/output/products_0000.json")
    if df_json_00 is None:
        raise ValueError("Schema file is invalid or empty")
    dtype_map = {
    "int64": "BIGINT",
    "float64": "DOUBLE PRECISION",
    "object": "TEXT",
    "datetime64[ns]": "TIMESTAMP",
    "bool": "BOOLEAN"
    }
    for col, dtype in df_json_00.dtypes.items():
        pg_type = dtype_map.get(str(dtype),"TEXT")
        columns.append(f'"{col}" {pg_type}')
    return columns

def load_data_to_db(columns):
    files = glob.glob("D:/crawl_tiki/output/products_*.json")
    config = load_config()
    column_names = [col.split()[0].replace('"','') for col in columns]
    with psycopg2.connect(**config) as conn:
        with conn.cursor() as cur:
            cur.execute("SHOW client_encoding;")
            print("LOAD encoding:", cur.fetchone())
            for f in files:
                df = safe_read_json(f)
                if df is None:
                    continue
                df = df.reindex(columns=column_names)
                df = df.where(pd.notnull(df), None)
                # convert df → CSV in memory
                df.to_csv(
                    "temp.csv",
                    index=False,
                    header=False,
                    na_rep='\\N',
                    encoding='utf-8'
                )
                # COPY vào PostgreSQL
                with open("temp.csv", "r", encoding="utf-8") as f:
                    cur.copy_expert(
                        f"""
                        COPY tiki_products ({",".join([f'"{c}"' for c in column_names])})
                        FROM STDIN
                        WITH CSV NULL '\\N' ENCODING 'UTF8'
                        """,
                        f
                    )
                print(f"Loaded file: {f}")
    print("All data loaded successfully")

def safe_read_json(file_path):
    try:
        if os.path.getsize(file_path) == 0:
            print(f"Skip empty file: {file_path}")
            return None

        return pd.read_json(file_path)

    except ValueError as e:
        print(f"Bad JSON file: {file_path} | {e}")
        return None

if __name__ == "__main__":
    columns = take_schema()
    create_table(columns)
    load_data_to_db(columns)