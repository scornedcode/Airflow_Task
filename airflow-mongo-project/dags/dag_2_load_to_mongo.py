import pendulum
from airflow.decorators import dag, task
from include import path_config 
from include import tasks       

@dag(
    dag_id='dag_2_load_to_mongo',
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    schedule=[path_config.PROCESSED_DATASET], 
    tags=['mongo', 'load']
)
def dag_2_load_to_mongo():
    """
    DAG 2: This DAG is triggered by the completion of DAG 1.
    It loads the final processed CSV file into MongoDB.
    """
    
    tasks.load_to_mongo(
        file_path=str(path_config.OUTPUT_FILE),
        conn_id="mongo_default"
    )

dag_2_load_to_mongo()