from airflow.sdk import dag, Param
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from hn_trends_explorer.data_acquisition import hist_data_pull
from hn_trends_explorer.data_load import bronze_load
from datetime import datetime, timezone, timedelta

# Write an airflow orchestration that will 
# run on a dily schedule
# should call the hist_data_pull.py to get the raw data, pass execution date to the script and delta days as well 
# followed by executing the python script that loads the data from raw files to duck db (bronze layer)
#   we should pass the execution date to the 2nd step as well 
# next it should execute the dbt steps of checking for schema drifts
# and finally run the dbt build command to create the silver and gold models. 
# in case of failure (job or task failures) - we should notify (as of now via email but can be done via slack) 

PROJECT = "/opt/airflow/projects/hn_trends_explorer"
DBT_DIR = PROJECT + "/hn_trends"
LOOKBACK_DAYS = 3
RUN_DATE   = "{{ params.custom_date or macros.ds_add(ds, -1) }}"
START_DATE = ("{{ macros.ds_add(params.custom_date or macros.ds_add(ds, -1), "
              "-((params.lk_bk_window | int) - 1)) }}")
DBT_VARS   = "'{start_date: " + START_DATE + ", end_date: " + RUN_DATE + " }'"
@dag(
    dag_id = 'populate_hn_trends', 
    description = 'Pulls data from Hacker news api and loads it using dbt to duckdb tables to power a dashboard',
    start_date = datetime(2026, 12, 17, tzinfo=timezone.utc), 
    schedule = '0 7 * * * ', # will run at 7 am every day 
    catchup=False,
    tages = ["hn_trends"], 
    max_active_runs= 1, # to prevent duckdb locks 
    params = {
               'custom_date': Param(
                title= "Pick Custom date to run DAG",
                default=None, 
                type = ["null", "string"], 
                description = "Optional- pick a date (YYYY-MM-DD) to override regular run date",
                format = "date" #render a calendar date picker in airflow UI
                ),
                "lk_bk_window":LOOKBACK_DAYS
    }, 
    dagrun_timeout = timedelta(minutes = 150),
    #setting default retries option for every dag task 
    default_args = { "retries" : 2, 
                     "retry_delay": timedelta(minutes= 5), 
                     "execution_timeout": timedelta(hours=1) #If any single task takes an hr , then fail that task
                   }
)

def taskflow_dag():
    #Define tasks within the dag context 
       
    fetch_hn_data = PythonOperator(
        task_id= "fetch_hacker_news_raw_files", 
        python_callable = hist_data_pull.initiate_pull, 
        # if custom date is provided then pull that if not then pull the one day from the logical execution date 
        # otherwise it is pulling the day when it has barely started 00:00 UTC
        op_kwargs={"execution_dt": RUN_DATE,
                    "lookback_window":"{{params.lk_bk_window}}"
                  }
    )

    load_bronze_data = PythonOperator(
        task_id = "load_bronze_tables", 
        python_callable = bronze_load.loader,
        op_kwargs={"execution_dt":RUN_DATE,
                    "lookback_window":"{{params.lk_bk_window}}"
                   }
    )
    #will be helpful if we are doing a fresh clone 
    install_dbt_pkgs = BashOperator(
        task_id = "dbt_pkgs_sync",
        bash_command = "dbt deps",
        cwd = DBT_DIR
    )

    drift_checks = BashOperator(
        task_id = "schema_drift_checks",
        retries = 0, # no need to retry if the drift test has failed 
        bash_command = "dbt build --full-refresh --select tag:schema_drift --vars " + DBT_VARS,
        cwd = DBT_DIR
    )

    build_models = BashOperator(
        task_id = "dbt_build_models", 
        bash_command = "dbt build  --exclude tag:schema_drift --vars " + DBT_VARS,
        cwd = DBT_DIR
    )

    
    #define task dependencies 
    (fetch_hn_data >> load_bronze_data >>install_dbt_pkgs >>
    drift_checks >> build_models)

taskflow_dag()
