import pandas as pd
import logging
from airflow.decorators import task
from include import funcs
from include import path_config 

@task.branch
def check_file_empty(file_path: str) -> str:
    """
    Checks if the file is empty.
    Returns task_id to branch to ('log_empty_file' or 'processing_group').
    """
    try:
        df = pd.read_csv(file_path, nrows=1) 
        if df.empty:
            logging.info("File is empty (0 rows). ")
            return 'log_empty_file'
    except pd.errors.EmptyDataError:
        logging.info("File is completely empty (EmptyDataError).")
        return 'log_empty_file'
    logging.info("File has data. Branching to 'processing_group'.")
    return 'processing_group' 

@task
def load_and_replace_nulls(file_path: str) -> str:
    """
    Loads data, replaces nulls, saves to intermediate file,
    and returns the path to the new file.
    """
    output_path = str(path_config.INTERMEDIATE_NULLS)
    logging.info(f"Loading data from {file_path}")

    path_config.create_directories()

    df = pd.read_csv(file_path)

    df_processed = funcs.perform_null_replacement(df)

    logging.info(f"Saving null-replaced data to {output_path}")
    df_processed.to_csv(output_path, index=False)
    
    return output_path

@task
def sort_data(input_path: str) -> str:
    """
    Loads from input_path, sorts, saves to new file,
    and returns the path to the new file.
    """
    output_path = str(path_config.INTERMEDIATE_SORTED)
    logging.info(f"Sorting data for file: {input_path}")
    
    df = pd.read_csv(input_path)
    df_processed = funcs.perform_sorting(df)
    
    logging.info(f"Saving sorted data to {output_path}")
    df_processed.to_csv(output_path, index=False)
    
    return output_path

@task(
    outlets=[path_config.PROCESSED_DATASET] 
)
def clean_content_and_save(input_path: str) -> str:
    """
    Loads from input_path, cleans content, saves to FINAL file,
    and returns the path to the final file.
    This task triggers the Dataset for DAG 2.
    """
    output_path = str(path_config.OUTPUT_FILE)
    logging.info(f"Cleaning content for file: {input_path}")
    
    df = pd.read_csv(input_path)
    df_processed = funcs.perform_content_cleaning(df)
    
    logging.info(f"Saving final processed data to {output_path}")
    df_processed.to_csv(output_path, index=False)
    
    return output_path

@task
def load_to_mongo(file_path: str, conn_id: str = "mongo_default"):
    """
    Loads the final processed CSV from file_path into MongoDB.
    """
    from pymongo import MongoClient
    from airflow.hooks.base import BaseHook

    logging.info(f"Loading final data from {file_path} to MongoDB.")
    
    conn = BaseHook.get_connection(conn_id)
    
    client = MongoClient(
        host=conn.host,
        port=conn.port
    )
    
    db_name = "tiktok_reviews_db"
    collection_name = "reviews"
    db = client[db_name]
    collection = db[collection_name]
    
    processed_df = pd.read_csv(file_path)

    if 'at' in processed_df.columns:
        processed_df['at'] = processed_df['at'].astype(str)
        
    records = processed_df.to_dict('records')

    logging.info(f"Deleting old data from {db_name}.{collection_name}")
    collection.delete_many({})
    
    logging.info(f"Inserting {len(records)} new records...")
    collection.insert_many(records)
    
    logging.info("Data load to MongoDB complete.")
    client.close()