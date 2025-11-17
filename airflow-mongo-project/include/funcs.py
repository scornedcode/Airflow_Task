import pandas as pd
import re
import logging

def perform_null_replacement(df: pd.DataFrame) -> pd.DataFrame:
    """Replaces all 'null' string values with '-'."""
    logging.info("Replacing 'null' values with '-'.")
    for col in df.columns:
        if df[col].dtype == 'object':
            df[col] = df[col].fillna('-')
            df[col] = df[col].apply(lambda x: '-' if str(x).lower() == 'null' else x)
    return df

def perform_sorting(df: pd.DataFrame) -> pd.DataFrame:
    """
    Sorts the DataFrame by 'at'.
    """
    
    sort_column = 'at' 
    
    logging.info(f"Sorting data by '{sort_column}'.")
    
    if sort_column not in df.columns:
        logging.error(f"Column '{sort_column}' not found for sorting.")
        raise ValueError(f"Missing '{sort_column}' column.")

    df[sort_column] = pd.to_datetime(df[sort_column])
    
    return df.sort_values(by=sort_column, ascending=True)

def _clean_text(text: str) -> str:
    """Helper to clean a single string (remove emojis, special chars)."""

    if not isinstance(text, str):
        return str(text)

    cleaned_text = re.sub(r'[^\w\s.,!?-]', '', text, flags=re.UNICODE)

    cleaned_text = re.sub(r'\s+', ' ', cleaned_text).strip()
    
    return cleaned_text

def perform_content_cleaning(df: pd.DataFrame) -> pd.DataFrame:
    """Cleans the 'content' column using _clean_text helper."""

    logging.info("Cleaning 'content' column.")
    
    clean_column = 'content'
    
    if clean_column not in df.columns:
        logging.error(f"Column '{clean_column}' not found for cleaning.")
        raise ValueError(f"Missing '{clean_column}' column.")

    df[clean_column] = df[clean_column].fillna('-').apply(_clean_text)
    
    return df