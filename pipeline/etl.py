import os
import pandas as pd
import requests
import datetime as dt 
from sqlalchemy import create_engine , text , event , inspect
import urllib
import pyodbc
from datetime import datetime
from rapidfuzz import process, fuzz

BASE_DIR = os.path.dirname(os.path.dirname(__file__))


params = urllib.parse.quote_plus(
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=AMRHANY\\SQLEXPRESS;"
    "DATABASE=Olist;"
    "Trusted_Connection=yes;"
)
connection_string = f"mssql+pyodbc:///?odbc_connect={params}"
engine = create_engine(connection_string)


log_file = "logs/etl_task_log.txt"
def write_log(message):
    time_now = dt.datetime.now().strftime(" %Y-%m-%d   %H:%M:%S")
    with open (log_file , "a" , encoding="utf-8" ) as log :
        log.write(f"[{time_now}]  {message}           \n")



def extract_and_tag(folder_path, source_type='local'):
    data = {}
    for file in os.listdir(folder_path):
        if file.endswith('.csv'):
            file_name = os.path.splitext(file)[0]  

            if source_type == 'local':
                df = pd.read_csv(os.path.join(folder_path, file),skip_blank_lines=True)
                print(f"📁 Loaded local: {file_name} -> {df.shape}")
                data[file_name] = df
    return data
def extract_api_all():
    url = 'http://localhost:5000/api/all'
    response = requests.get(url)

    data = {}
    if response.status_code == 200:
        files_data = response.json()
        for file_name, content in files_data.items():
            if isinstance(content, dict) and 'error' in content:
                print(f"❌ Error loading {file_name}: {content['error']}")
                continue
            df = pd.DataFrame(content)
            name = os.path.splitext(file_name)[0]
            data[name] = df
            print(f"🌐 Loaded from API: {name} -> {df.shape}")
    else:
        print(f"❌ Failed to fetch API data. Status code: {response.status_code}")
    
    return data
def run_extraction():
    local_path = os.path.join(BASE_DIR, 'data/pipeline_files')

    local_data = extract_and_tag(local_path, source_type='local')
    api_data = extract_api_all()

    all_data = {**local_data, **api_data}

    print("\n✅ Total files loaded:", len(all_data))
    return all_data

all_data = run_extraction()

primary_key_indexes = {
    "olist_customers_dataset": [0],  # customer_id
    "olist_orders_dataset": [0],     # order_id
    "olist_order_items_dataset": [0, 1],  # order_id + order_item_id
    "olist_products_dataset": [0],   # product_id
    "olist_sellers_dataset": [0],    # seller_id
    "product_category_name_translation": [0],
    "olist_order_reviews_dataset" : [0],
    "olist_order_payments_dataset" : [0,1],
    "olist_geolocation_dataset": [0,1,2]
}



def normalize_zip_codes(df, col_name):
    try:
        df[col_name] = df[col_name].astype(str).str.zfill(5)
        padded_count = df[col_name].str.len().eq(5).sum()
        write_log(f"ZIP codes in column '{col_name}' normalized — {padded_count} records padded with leading 0.")
        print(f"📬 ZIP normalization complete: {padded_count} modified.")
    except Exception as e:
        write_log(f"❌ Failed to normalize ZIP codes. Error: {e}", level="error")
        print(f"❌ ZIP normalization failed. Error: {e}")
def clean_city_names_efficient(df, col_index, reference_series, threshold=90):
    try:
        target_col = df.columns[col_index]
        df[target_col] = df[target_col].astype(str).str.lower().str.strip()
        reference = reference_series.dropna().astype(str).str.lower().str.strip().unique().tolist()
        unique_vals = df[target_col].dropna().unique().tolist()
        mapping = {}
        for val in unique_vals:
            match, score, _ = process.extractOne(val, reference, scorer=fuzz.token_sort_ratio)
            if score >= threshold:
                mapping[val] = match
            else:
                mapping[val] = val
        df[target_col] = df[target_col].map(mapping)
        corrected_count = sum(1 for k, v in mapping.items() if k != v)
        print(f"✅ Cleaned '{target_col}' — {corrected_count} values changed.")
        sample = [(k, v) for k, v in mapping.items() if k != v][:10]
        if sample:
            print("🧪 Example corrections:")
            for orig, new in sample:
                print(f"   🔁 '{orig}' → '{new}'")
        write_log(f"Cleaned city names in column '{target_col}' — {corrected_count} values corrected.")
    except Exception as e:
        write_log(f"❌ Error cleaning city names in column index {col_index}: {e}", level="error")
        print(f"❌ Error during cleaning: {e}")
def check_duplicates(df, col_index=None, remove=False, df_name="DataFrame"):
    try:
        if col_index is not None:
            # Handle list or single int
            if isinstance(col_index, int):
                col_index = [col_index]
            col_names = [df.columns[i] for i in col_index]
            duplicates = df[df.duplicated(subset=col_names, keep=False)]
        else:
            duplicates = df[df.duplicated(keep=False)]
        count = len(duplicates)
        if count == 0:
            write_log(f"✅ No duplicates found in {df_name}.")
            print(f"✅ No duplicates in {df_name}")
        else:
            print(f"⚠️ Found {count} duplicate rows in {df_name}")
            if remove and col_index is not None:
                save_error_table(duplicates, df_name, issue_type="duplicates")
                df.drop_duplicates(subset=col_names, keep='first', inplace=True)
            elif col_index is None:
                write_log(f"⚠️ Found {count} full-row duplicate entries in {df_name}.")
            else:
                write_log(f"⚠️ Found {count} duplicate entries in columns {col_names} of {df_name}.")
    except Exception as e:
        write_log(f"❌ Failed to check duplicates in {df_name}. Error: {e}", level="error")
        print(f"❌ Error checking duplicates in {df_name}: {e}")
def check_nulls(df, col_index=None, remove=False, df_name="DataFrame"):
    try:
        if col_index is not None:
            # Handle single index or list of indexes
            if isinstance(col_index, int):
                col_names = [df.columns[col_index]]
            elif isinstance(col_index, list):
                col_names = [df.columns[i] for i in col_index]
            else:
                raise ValueError("col_index must be an int, list of ints, or None.")
            null_rows = df[df[col_names].isnull().any(axis=1)]
        else:
            col_names = df.columns.tolist()
            null_rows = df[df.isnull().any(axis=1)]
        count = len(null_rows)
        if count == 0:
            write_log(f"✅ No null values found in {df_name}.")
            print(f"✅ No nulls in {df_name}")
        else:
            print(f"⚠️ Found {count} rows with nulls in {df_name}")
            if remove and col_index is not None:
                save_error_table(null_rows, df_name, issue_type="nulls")
                df.dropna(subset=col_names, inplace=True)
            elif col_index is None:
                write_log(f"⚠️ Found {count} rows with nulls in {df_name} (any column).")
            else:
                write_log(f"⚠️ Found {count} null entries in columns {col_names} of {df_name}.")
    except Exception as e:
        write_log(f"❌ Failed to check nulls in {df_name}. Error: {e}", level="error")
        print(f"❌ Error checking nulls in {df_name}: {e}")
def strip_whitespace_from_columns(df, columns=None):
    if columns is None:
        columns = df.select_dtypes(include=['object', 'string']).columns
    else:
        columns = [col for col in columns if col in df.columns]
    for col in columns:
        df[col] = df[col].astype(str).str.strip()
    return df
def save_error_table(df_errors, df_name, issue_type):
    try:
        error_dir = "error_tables"
        os.makedirs(error_dir, exist_ok=True)

        filename = f"{df_name}_{issue_type}_error_table.csv"
        filepath = os.path.join(error_dir, filename)

        df_errors.to_csv(filepath, index=False)
        write_log(f"⚠️ Saved {len(df_errors)} '{issue_type}' rows from '{df_name}' to error table at '{filepath}'")
    except Exception as e:
        write_log(f"❌ Failed to save error table for '{df_name}' ({issue_type}). Error: {e}", level="error")
        print(f"❌ Failed to save error table for '{df_name}' ({issue_type}). Error: {e}")
def check_primary_key(df, col_index, df_name="DataFrame", remove=False):
    print(f"\n🔑 Checking primary key constraint on '{df_name}' using column(s): {col_index}")
    write_log(f"🔍 Checking primary key on '{df_name}' with column index(es): {col_index}")

    check_nulls(df, col_index=col_index, remove=remove, df_name=df_name)
    check_duplicates(df, col_index=col_index, remove=remove, df_name=df_name)

    return df
def transform_data(all_data):
    print("\n🔧 Starting transformations...")

    if "olist_customers_dataset" in all_data:
        normalize_zip_codes(all_data["olist_customers_dataset"], "customer_zip_code_prefix")

    if "olist_geolocation_dataset" in all_data : #and "olist_sellers_dataset.csv" in all_data:
        clean_city_names_efficient(
    df=all_data["olist_geolocation_dataset"],
    col_index=3,
    reference_series=all_data["olist_sellers_dataset"].iloc[:, 2],
    threshold=85)

        normalize_zip_codes(all_data["olist_geolocation_dataset"], "geolocation_zip_code_prefix")
    
    if "olist_sellers_dataset" in all_data :
        normalize_zip_codes(all_data["olist_sellers_dataset"], "seller_zip_code_prefix")
    # 🔎 Check duplicates in all loaded DataFrames
    print("\n🔍 Checking for duplicate rows and null values in all DataFrames...")
    
    for name, df in all_data.items():
        base_name = name.replace(".csv", "")
        check_duplicates(df, col_index=None, remove=True, df_name=base_name)
        check_nulls(df, col_index=None, remove=True, df_name=base_name)
        strip_whitespace_from_columns(df)
    #checking all primary keys
    if "olist_customers_dataset" in all_data:
        all_data["olist_customers_dataset"] = check_primary_key(
        df=all_data["olist_customers_dataset"],
        col_index=0,
        df_name="olist_customers_dataset",
        remove=True)
    if "olist_geolocation_dataset" in all_data:
        all_data["olist_geolocation_dataset"] = check_primary_key(
        df=all_data["olist_geolocation_dataset"],
        col_index=[0,1,2],
        df_name="olist_geolocation_dataset",
        remove=True)
    if "olist_order_items_dataset" in all_data:
        all_data["olist_order_items_dataset"] = check_primary_key(
        df=all_data["olist_order_items_dataset"],
        col_index=[0,1],
        df_name="olist_order_items_dataset",
        remove=True)
    if "olist_orders_dataset" in all_data:
        all_data["olist_orders_dataset"] = check_primary_key(
        df=all_data["olist_orders_dataset"],
        col_index=[0],
        df_name="olist_orders_dataset",
        remove=True)
    if "olist_products_dataset" in all_data:
        all_data["olist_products_dataset"] = check_primary_key(
        df=all_data["olist_products_dataset"],
        col_index=[0],
        df_name="olist_products_dataset",
        remove=True)  
    if "olist_sellers_dataset" in all_data:
        all_data["olist_sellers_dataset"] = check_primary_key(
        df=all_data["olist_sellers_dataset"],
        col_index=[0],
        df_name="olist_sellers_dataset",
        remove=True)
    if "product_category_name_translation" in all_data:
        all_data["product_category_name_translation"] = check_primary_key(
        df=all_data["product_category_name_translation"],
        col_index=[0],
        df_name="product_category_name_translation",
        remove=True)  
    if "olist_order_payments_dataset" in all_data:
        all_data["olist_order_payments_dataset"] = check_primary_key(
        df=all_data["olist_order_payments_dataset"],
        col_index=[0,1],
        df_name="olist_order_payments_dataset",
        remove=True)
    if "olist_order_reviews_dataset" in all_data:
        all_data["olist_order_reviews_dataset"] = check_primary_key(
        df=all_data["olist_order_reviews_dataset"],
        col_index=[0],
        df_name="olist_order_reviews_dataset",
        remove=True)

    return all_data


all_data =  transform_data(all_data)

df_products = all_data['olist_products_dataset']
df_geolocation = all_data['olist_geolocation_dataset']
df_sellers = all_data['olist_sellers_dataset']


#load all tables into database 
def load_tables_with_pk(engine, df_dict, primary_key_indexes, if_exists="replace"):
    import pandas as pd
    from sqlalchemy import inspect

    raw_conn = engine.raw_connection()
    cursor = raw_conn.cursor()
    inspector = inspect(engine)

    for table_name, df in df_dict.items():
        if not isinstance(df, pd.DataFrame) or df.empty or df.shape[1] == 0:
            print(f"⚠️ Skipping '{table_name}': not a valid or empty DataFrame.")
            continue

        pk_indexes = primary_key_indexes.get(table_name, [])
        pk_columns = [df.columns[i] for i in pk_indexes]

        # Check if table already exists
        table_exists = table_name in inspector.get_table_names()

        if if_exists == "replace" and table_exists:
            cursor.execute(f"DROP TABLE {table_name}")
            raw_conn.commit()
            table_exists = False
            print(f"🗑️ Dropped existing table '{table_name}'")

        if not table_exists:
            # Define column types
            col_defs = []
            for col in df.columns:
                if df[col].dtype == 'int64':
                    col_type = 'INT'
                elif df[col].dtype == 'float64':
                    col_type = 'FLOAT'
                elif df[col].dtype == 'datetime64[ns]':
                    col_type = 'DATETIME'
                else:
                    col_type = 'VARCHAR(255)'
                col_defs.append(f"[{col}] {col_type}")

            table_columns_sql = ', '.join(col_defs)
            if pk_columns:
                table_columns_sql += f", PRIMARY KEY ({', '.join(f'[{col}]' for col in pk_columns)})"

            create_sql = f"CREATE TABLE {table_name} ({table_columns_sql})"
            cursor.execute(create_sql)
            raw_conn.commit()
            print(f"✅ Created table '{table_name}' with PK: {pk_columns}")
        else:
            if if_exists == "replace":
                cursor.execute(f"TRUNCATE TABLE {table_name}")
                raw_conn.commit()
                print(f"🧹 Truncated table '{table_name}'")

        # Load data
        df.to_sql(table_name, engine, if_exists="append", index=False)
        print(f"✅ Loaded table '{table_name}'\n")

    cursor.close()
    raw_conn.close()

load_tables_with_pk(engine, all_data, primary_key_indexes, if_exists="replace")



#create slowly changing dimension to product table  
def archive_changed_records_only(df_new, engine, table_name, primary_key_cols):
    """
    Archive changed rows (based on diff) into a history table. 
    Assumes current table already exists and is not modified by this function.
    
    Parameters:
        df_new (pd.DataFrame): New incoming data.
        engine (sqlalchemy.Engine): SQLAlchemy engine.
        table_name (str): Name of current table (already exists).
        primary_key_cols (list): List of primary key column names.
    """
    now = pd.Timestamp.now()
    df_new = df_new.drop_duplicates(subset=primary_key_cols).copy()
    df_new['updated_at'] = now
    df_new.set_index(primary_key_cols, inplace=True)

    # Load existing table
    try:
        df_existing = pd.read_sql(f"SELECT * FROM [{table_name}]", con=engine)
        df_existing.drop_duplicates(subset=primary_key_cols, inplace=True)
        df_existing.set_index(primary_key_cols, inplace=True)
    except Exception as e:
        print(f"⚠️ Couldn't read table '{table_name}': {e}")
        return

    # Detect changed records
    common_cols = sorted(set(df_new.columns) & set(df_existing.columns) - {'updated_at'})
    df1 = df_existing.loc[df_existing.index.intersection(df_new.index), common_cols].sort_index().astype(str)
    df2 = df_new.loc[df1.index, common_cols].sort_index().astype(str)

    changed_index = df2[df1 != df2].dropna(how='all').index

    if changed_index.empty:
        print("✅ No changes to archive.")
        return

    # Archive old rows
    archived = df_existing.loc[changed_index].copy()
    archived['valid_from'] = archived.get('updated_at', pd.NaT)
    archived['valid_to'] = now
    archived.drop(columns=['updated_at'], errors='ignore', inplace=True)

    history_table = f"{table_name}_history"
    archived.reset_index().to_sql(history_table, con=engine, if_exists='append', index=False)
    print(f"📦 Archived {len(archived)} changed rows into '{history_table}'")

archive_changed_records_only(df_products, engine, "olist_products_dataset", ["product_id"])





#create is deleted into sellers table 
def load_soft_delete_new(df_new, table_name, engine, key='seller_id'):
    from sqlalchemy import text
    import pandas as pd

    now = pd.Timestamp.now()

    if key not in df_new.columns:
        raise ValueError(f"❌ '{key}' column not found in input data")

    df_new = df_new.drop_duplicates(subset=key).copy()
    df_new['updated_at'] = now
    df_new['is_deleted'] = 0
    df_new.set_index(key, inplace=True)

#loading data
    try:

        with engine.begin() as conn:
            conn.execute(text(f"""
                IF COL_LENGTH('{table_name}', 'is_deleted') IS NULL
                    ALTER TABLE {table_name} ADD is_deleted INT DEFAULT 0
            """))
            conn.execute(text(f"""
                IF COL_LENGTH('{table_name}', 'updated_at') IS NULL
                    ALTER TABLE {table_name} ADD updated_at DATETIME
            """))

        df_existing = pd.read_sql(f"SELECT * FROM {table_name} WHERE is_deleted = 0", con=engine)
        df_existing.set_index(key, inplace=True)

    except Exception as e:

        df_new_reset = df_new.reset_index()
        df_new_reset.to_sql(table_name, con=engine, if_exists='replace', index=False)

        try:
            with engine.begin() as conn:
                conn.execute(text(f"""
                    ALTER TABLE {table_name}
                    ADD PRIMARY KEY ({key})
                """))
            print(f"✅ First load: Inserted {len(df_new)} rows into {table_name} with primary key on '{key}'")
        except Exception as e:
            print(f"⚠️ Data inserted, but failed to set primary key on '{key}': {e}")
        return

    compare_cols = sorted(set(df_new.columns) & set(df_existing.columns) - {'updated_at', 'is_deleted'})
    df1 = df_existing.loc[df_existing.index.intersection(df_new.index), compare_cols].sort_index().astype(str)
    df2 = df_new.loc[df1.index, compare_cols].sort_index().astype(str)

    changed_ids = df2[df1 != df2].dropna(how='all').index
    new_ids = df_new.index.difference(df_existing.index)
    affected = df_new.loc[changed_ids.union(new_ids)].copy()

    if affected.empty:
        print("✅ No changes detected.")
        return

    print(f"🔁 {len(affected)} new or changed rows")

    if not changed_ids.empty:
        ids = "', '".join(changed_ids.astype(str))
        update = f"UPDATE {table_name} SET is_deleted = 1 WHERE {key} IN ('{ids}') AND is_deleted = 0"
        with engine.begin() as conn:
            conn.execute(text(update))
        print(f"🧹 Marked {len(changed_ids)} old rows as deleted")

    # إدخال النسخ الجديدة
    affected.reset_index().to_sql(table_name, con=engine, if_exists='append', index=False)
    print(f"✅ Inserted {len(affected)} rows into {table_name}")

#load_soft_delete_new( df_sellers,  "olist_sellers_dataset", engine , "seller_id")