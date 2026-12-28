import argparse
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
import os
import duckdb

#duckdb.sql("SELECT 'Hello World'").show()
#for the files which are in data_acquisition/raw_data - load them into a duck db table 
#The program should take the date as an argument and load for that date 
# need to traverse the story and comment folders
# We need to create a table that will hold the raw data with the following columns 
# 1. the date representing the folder (dt), 
# 2. data_type (story/comment)
# 3. the full json will be in 1 column (raw_data), 
# 4. date it was loaded and (data_load_dt)
# 5. the source file it came from  (src_file)
# 6. dag name that populated this table 
 

class LoadBronzeData: 

    def __init__(self, start_dt:date, tdelta:int, dag_id:str | None = None, task_id:str | None = None ):
        self.__logger = logging.getLogger(__name__)
        # Airflow dag_id / task_id that loaded the rows (bronze.raw_data.loaded_by_dag / dag_task_name).
        # None for manual runs, which stores NULL.
        self.dag_id = dag_id
        self.task_id = task_id
        #self.proc_date = date_to_be_processed #processing date
        self.exec_date = start_dt # datetime.now()
        self.delta_days = tdelta
        self.project_root= Path(__file__).resolve().parent.parent.parent.parent
        self.db_dir = Path(os.environ.get("DATA_DIR", self.project_root/"data"))
        self.db_path = Path(self.db_dir/"hn_trends.duckdb")
        #self.raw_file_dir = Path(f"{Path(__file__).resolve().parent.parent}/data_acquisition/raw_data/{self.proc_date}")


    def compute_date_range(self):
        #This function will take delta days as a parameter 
        #delta days will decide how many days back we want to go from execution date 
        return [self.exec_date - timedelta(days=i) for i in range(self.delta_days)]
        


    def set_duckdb_ddl(self):
        ddl_file = (Path(__file__).parent/"bronze_ddl.sql").read_text()
        try :
            with duckdb.connect(str(self.db_path)) as con :
                con.execute(ddl_file)
                #print(con.execute("show all tables;").fetchall())
                print(con.execute("""
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'bronze'
                    """).fetchall())
            self.__logger.info("Bronze ddl executed, table created")
        except Exception as e: 
            self.__logger.error(f"Error in ddl execution when creating bronze schema/tables : {e}")

    def cleanup_duckdb_dml(self, dt:date):
        # This will delete the entries in the bronze.raw_data table for the provided processing date 
       dml_file =(Path(__file__).parent/"bronze_cleanup_dml.sql").read_text()
       params = {"dt_param": dt}
       try: 
            with duckdb.connect(str(self.db_path)) as con :
                    delete_cnt = con.execute(dml_file, params).fetchone()
                    self.__logger.info(f"Deleted {delete_cnt} entries from bronze.raw_data table for dt = {dt}")
       except Exception as e: 
            self.__logger.error(f"Encountered an exception while deleting from raw_data table in bronze {e}")
   
    def load_duckdb_dml (self, ld_path, dt:date ):
        #This will load the raw json files into the duckdb bronze table for the provided processing date
        dml_file =(Path(__file__).parent/"bronze_dml.sql").read_text()
        try : 
            with duckdb.connect(str(self.db_path)) as con :
                for json_file_path in ld_path.rglob("*.json"):
                    self.__logger.info(f"Load file set to: {json_file_path}")
                    file_contents = json_file_path.read_text()
                    if "comment" in str(json_file_path):
                        file_type = "comment"
                    if "story" in str(json_file_path): 
                        file_type = "story"   
                    #self.__logger.info(f"file_type set to -{file_type}")
                    params = {"dt_param": dt, "file_type": file_type,  "src_file_param":str(json_file_path), "file_txt_param": file_contents,
                              "dag_id_param": self.dag_id, "task_id_param": self.task_id}
                    con.execute(dml_file, params)
            self.__logger.info(f'Inserted fresh data for dt = {dt}')
        except Exception as e: 
            self.__logger.error(f'Encountered error when inserting data into bronze layer for dt = {dt}, {e}')

    def query_data(self):
        self.__logger.info('Print the # of rows in raw_data table :')
        with duckdb.connect(str(self.db_path)) as con :
            print(con.execute ("select count(*) from bronze.raw_data;").fetchall())
            
    def set_load_dir (self, dt):
        file_load_path = Path(__file__).resolve().parent.parent
        path = Path(f"{file_load_path}/data_acquisition/raw_data/{dt}")

        if path.exists():
              self.__logger.info(f" Raw data load dir path set to -> {path}")
              self.set_duckdb_ddl()
              self.cleanup_duckdb_dml(dt)
              self.load_duckdb_dml(path, dt)
              self.query_data()
        else :
            self.__logger.info(f"The provided date folder -{dt} does not exist. Need to pull the data for provided date from hacker news api first.")
            raise RuntimeError(f"Exiting because the program failed to load data for date - {dt}. No raw data exists for it.")
  

def loader(execution_dt, lookback_window:int, dag_id:str | None = None, task_id:str | None = None):
    logger = logging.getLogger(__name__)

    exec_date = date.fromisoformat(execution_dt)
    delta_days = lookback_window

    dl = LoadBronzeData(exec_date, delta_days, dag_id, task_id)
    dt_range = dl.compute_date_range()
    for dt in dt_range: 
        dl.set_load_dir(dt)

def main():
    # Thin CLI wrapper for manual runs; Airflow calls loader() directly.
    # Logging is configured only here: under Airflow, Airflow's own logging setup is used.
    logging.basicConfig(
        level = logging.INFO, #minimum threshold for logging
        format="{levelname}:{name}:{message}",
        style ="{"
        )

    parser = argparse.ArgumentParser(description="Load raw HN JSON files into the DuckDB bronze layer.")
    parser.add_argument("--exec-date", required=True, help="YYYY-MM-DD, latest day to load")
    parser.add_argument("--lookback-days", type=int, required=True,
                        help="no. of days to load, counting back from exec-date (inclusive)")
    args = parser.parse_args()
    loader(args.exec_date, args.lookback_days)


if __name__ == "__main__":
    main()
