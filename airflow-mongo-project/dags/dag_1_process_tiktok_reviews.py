import pendulum
from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from airflow.decorators import task_group        
from airflow.sensors.filesystem import FileSensor
from include import path_config
from include import tasks

@dag(
    dag_id='dag_1_process_reviews',
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None, 
    catchup=False,
    tags=['process']
)
def dag_1_process_tiktok_reviews():
    """
    DAG 1: Senses a file, processes it (clean, sort),
    and saves the final result, producing a Dataset.
    """

    wait_for_file = FileSensor(
        task_id='wait_for_input_file',
        filepath=str(path_config.INPUT_FILE),
        poke_interval=10,  
        timeout=300,      
        mode='poke',
        fs_conn_id='fs_default' 
    )

    log_empty_file = BashOperator(
        task_id='log_empty_file',
        bash_command=f"echo 'File {path_config.INPUT_FILE} is empty or does not exist.'"
    )

    check_file_task = tasks.check_file_empty(
        file_path=str(path_config.INPUT_FILE)
    )

    @task_group(group_id='processing_group') 
    def processing_task_group():
        """A TaskGroup for all data processing steps."""
        
        path_1 = tasks.load_and_replace_nulls(
            file_path=str(path_config.INPUT_FILE)
        )
        
        path_2 = tasks.sort_data(
            input_path=path_1
        )
        
        tasks.clean_content_and_save(
            input_path=path_2
        )
    
    processing_group_instance = processing_task_group()

    wait_for_file >> check_file_task
    
    check_file_task >> [log_empty_file, processing_group_instance]

dag_1_process_tiktok_reviews()