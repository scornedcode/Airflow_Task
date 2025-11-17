import logging
from pathlib import Path
from airflow.datasets import Dataset 

BASE_DIR = Path('/opt/airflow')
DATA_DIR = BASE_DIR / 'data'
PROCESSED_DIR = BASE_DIR / 'processed_data'
INTERMEDIATE_DIR = PROCESSED_DIR / 'intermediate'

INPUT_FILE = DATA_DIR / 'tiktok_google_play_reviews.csv'

INTERMEDIATE_NULLS = INTERMEDIATE_DIR / '1_replaced_nulls.csv'
INTERMEDIATE_SORTED = INTERMEDIATE_DIR / '2_sorted.csv'
INTERMEDIATE_CLEANED = INTERMEDIATE_DIR / '3_cleaned_content.csv' 


OUTPUT_FILE = INTERMEDIATE_CLEANED 

PROCESSED_DATASET = Dataset(f'dataset://{OUTPUT_FILE}')

def create_directories():
    """Creates processed and intermediate directories if they don't exist."""
    logging.info("Checking and creating directories...")
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    INTERMEDIATE_DIR.mkdir(parents=True, exist_ok=True)
    logging.info(f"Ensured directories exist: {PROCESSED_DIR}, {INTERMEDIATE_DIR}")