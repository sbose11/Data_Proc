import requests 
import logging
from pathlib import Path
import shutil
import time
from datetime import date, datetime, timedelta, timezone,  time as dt_time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import json
import argparse


class Throttle:
    def __init__(self, min_interval):
        self.min_interval = min_interval
        self._last = 0.0

    def wait(self):
        elapsed = time.monotonic() - self._last
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last = time.monotonic()

class DataLoad:

    def __init__(self, dt:date):
        self._logger = logging.getLogger(__name__)
        
        #self._exec_ts = datetime.now(timezone.utc).timestamp()
        #self._exec_dt_tm = datetime.fromtimestamp(self._exec_ts, tz=timezone.utc) 

        self.exec_dt = dt
        
        #Set local path where we want to save the json files 
        self._base_dir= Path(__file__).resolve().parent 
        self._logger.info(f"Base Dir set to -{self._base_dir}")

        #Set the api endpoint 
        self._base_url = "https://hn.algolia.com/api/v1"

        #settings for retrying the get call if there is a timeout issue 
        retry_strategy = Retry( 
            total = 4, #max_retries
            status_forcelist = [429, 500, 502, 503, 504], #codes that should trigger a retry
            allowed_methods= ["GET"],
            backoff_factor = 1 #sets exponential wait times between retries
        )
        adapter = HTTPAdapter(max_retries = retry_strategy)
        self.session = requests.Session()
        self.session.mount("https://",adapter) # any https request - retry policy will be applied 

        self._cmt_retrieval_fail= {} # will contain the day and the story_ids for which we failed to retrieve the comments even after retries. 


    # @property
    # def execution_dt(self):
    #     return {"datetime" : self._exec_dt_tm, 
    #             "timestamp": self._exec_ts
    #             }

    @property 
    def get_failed_comments(self):
        return self._cmt_retrieval_fail

    # get list of dates for which data needs to be pulled 
    # using delta days 
    def dates_list(self, tdelta:int):
        if tdelta < 7:
            #end_dt = self._exec_dt_tm.date()
            return [self.exec_dt - timedelta(days=i) for i in range(tdelta)]
        else:
            return []
            
       

    def get_stories(self, start_ts, end_ts):

        # this endpoint orders results in strict reverse chronological order (newest first)
        search_url = f"{self._base_url}/search_by_date"
        
        search_payload = {
                            "tags":"story",
                            "numericFilters":f"created_at_i >={start_ts}, created_at_i<={end_ts}" ,

                            # no of results to show on a given page (20 is default, 1000 is max)
                            "hitsPerPage":1000
                        }
        #self._logger.info(f" Search URL value :{search_url}{search_payload}") 

        try: 
            #providing 5 sec window for estblishing connection and 30 sec read window(for server to send response bytes)           
            response = self.session.get(search_url, params=search_payload, timeout=(5, 30))
            response.raise_for_status()
            self._logger.info(f"Retrieved story from search endpoint, response.status_code::{response.status_code}")
            data = response.json() # returns dict 
            return data
        except requests.exceptions.HTTPError as h_err:  #catches bad status code from raise_for_status()
            self._logger.error(f"Exception occured when getting data from search_endpoint:{h_err}") 
        except Exception as err:
            self._logger.error(f"Exception occured when pulling from search api -  {err}")
    
    
    def get_comments (self, story_id):
        item_url = f"{self._base_url}/items/{story_id}"
        #self._logger.info(f"Item URL value :{item_url}")
        try:
            #providing 5 sec window for estblishing connection and 30 sec read window(for server to send response bytes)
            response = self.session.get(item_url, timeout=(5,30))
            response.raise_for_status()
            #self._logger.info(f"Retrieved Comments for Story_id-{story_id}")
            data = response.json()
            return data
        except requests.exceptions.HTTPError as h_err:  #catches bad status code from raise_for_status()
            self._logger.error(f"Exception occured when getting data from comment_endpoint:{h_err}") 
            return None
        except Exception as err:
            self._logger.error(f"Exception occured when pulling from comment api for story_id {story_id} -  {err}")
            return None
    
    def set_local_directory(self, dt :str):
        #set the file path where we want to store the data 
        filepath = Path(f"{self._base_dir}/raw_data/{dt}/")

        if filepath.exists():
            shutil.rmtree(filepath)

        #helps with dynamic creation of directories
        filepath.mkdir(parents=True, exist_ok = True)
        self._logger.info(f"Filepath set to - {filepath}")
       
        #create the type subfolders under it 
        sub_folder1 = filepath/"comment"
        sub_folder2 = filepath/"story"

        sub_folder1.mkdir(parents=True, exist_ok = True)
        sub_folder2.mkdir(parents=True, exist_ok = True)

        return filepath
   
    #type shows if the file is of type 'story' or 'comment'
    #ts is the timestamp when the story/comment was created
    def write_json(self, data, fpath :str, type: str,  ts, story_id):
       
        filepath = Path(f"{fpath}/{type}/{story_id}_{ts}.json")
        #write this file 
        try:
            with open(filepath, "w",encoding= "utf-8") as file:
                json.dump(data, file, indent=4)
                self._logger.info (f"{type} file written at {filepath} ")

        except Exception as err: 
            self._logger.error(f"Problem writing json {type} : {err}")

    def pull_day(self, day, start_ts, end_ts, f_path, throttle):
        
        curr_max_ts = end_ts
        while curr_max_ts >= start_ts:

            #the search url will return 1000 hits/results maximum. If we want we can break it(1000 hits) into 10 pages or 100 
            #but the problem is we cannot get more than 1000 results at a time. 
            #We are trying to get all stories submitted since yesterday, that number can be > 1000 so 
            #we have to iterate or call the api multiple times with a different  timestamp filter to 
            #return all the stories submitted between the timestamp values 
            
            raw_data = self.get_stories(start_ts, curr_max_ts)

            if raw_data is None: 
                #all retries exhausted, this is a failure, stop further processing
                raise RuntimeError(f"Story pull failed for {day} (curr_max_ts={curr_max_ts})")

            #else:
            #extract the hits list from raw data
            hits = raw_data["hits"] # will give a list of dicts

            if not hits:
                self._logger.info(f"No stories were posted for -> {day} ")
                break # break from while loop, if hits is empty 
            else: 
                all_comments =[]
                cmt_cntr = 0
                #iterate through the hits
                for itm in hits: 
                    story_id= itm["story_id"]
                    story_comment_cnt = itm["num_comments"]
                    story_creation_ts = itm["created_at_i"]

                    cmt_cntr = cmt_cntr + 1
                    #if the story has comments under it, pull the comment tree for that story_id
                    if story_comment_cnt > 0:  
                        throttle.wait()
                        comments_tree = self.get_comments(story_id)
                        if comments_tree:
                            all_comments.append(comments_tree)
                        else: 
                            #there was a problem pulling the comment 
                            #all retires were exhausted 
                            # we just want to track the story_ids of these cases by day 
                            self._cmt_retrieval_fail.setdefault(day, []).append(story_id)
                            self._logger.error(f"Failed to pull comment tree for story_id -{story_id}")

                    # To avoid creating a comment file for every story and end up with large number of files,
                    # we will combine the comments from 250 stories and write them to the disk
                    # the file will be tagged with the last story_id and its creation_timestamp
                    if all_comments is not None and cmt_cntr == 250:    
                        self.write_json(all_comments, f_path, 'comment', str(story_creation_ts), str(story_id)) 
                        cmt_cntr = 0
                        all_comments =[]
                
                #whatever is left write it to disk
                if all_comments is not None and cmt_cntr > 0:
                    self.write_json(all_comments, f_path, 'comment', str(story_creation_ts), str(story_id))

                #write the file containing all the stories retrieved
                self.write_json(raw_data, f_path, 'story',  str(story_creation_ts), str(story_id))

                #set the parameters for pagination via timestamps
                #Since we have capped the nb of hits to 1000 per page, if the
                #nbhits is greater than 1000 then we have more pages to traverse
                if raw_data["nbHits"]>1000:
                    #retrieve the record with minimum timestamp from the hits list returned
                    rec_with_min_ts = min(hits, default=None, key=lambda x:x["created_at_i"]) 

                    curr_max_ts = float(rec_with_min_ts["created_at_i"])
                    self._logger.info(f'curr_min_ts -> {curr_max_ts}, will do another pull for this day ->exit{day} to retrieve next set of 1000 stories.')
                else:
                    self._logger.info(f'Reached iterating through all the stories for day -{day}') 
                    break   
            
    
    def close(self):
        self.session.close()

    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc, tb):
        self.close()

def initiate_pull(execution_dt, lookback_window:int ):

    logger = logging.getLogger(__name__)

    #reprocess_comment_dict ={}

    #using half of a second as min_interval to control api calls
    throttle = Throttle(min_interval=0.50) 
    
    #Set this variable to control how many days of data we want to pull
    # as of now it will pull only for the day the script is executing
    #if we want to pull yesterday and today set it to 2 and so on
    delta_days = lookback_window 
    exec_dt = date.fromisoformat(execution_dt) 
    
    with DataLoad(exec_dt) as dl:
    
        days_list = dl.dates_list(delta_days)
        if not days_list: 
            logger.error("Set delta_days to a value less than 7 to continue with the data pull.")
            raise RuntimeError("We cannot pull more than 7 days of data at a time, please set delta days value to < 7")
        else:
            print(days_list) 
            for day in days_list:
                start_dttm= datetime.combine(day, dt_time.min, tzinfo=timezone.utc)
                start_ts = start_dttm.timestamp()
                end_dttm =  datetime.combine(day, dt_time.max, tzinfo=timezone.utc)
                end_ts = end_dttm.timestamp()

                logger.info(f"Processing for day : {start_dttm} - {start_ts} to {end_dttm} - {end_ts}")
                
                #start with a clean date folder 
                f_path = dl.set_local_directory(str(day))
                
                dl.pull_day(day, start_ts, end_ts, f_path, throttle)
                if dl.get_failed_comments: 
                   logger.info(f"Story-ids where the comment pulls failed: {dl.get_failed_comments}")
                   #can add a function to reprocess this list later 
                

def main():
    # Thin CLI wrapper for manual runs; Airflow calls initiate_pull() directly.
    # Logging is configured only here: under Airflow, Airflow's own logging setup is used.
    logging.basicConfig(
        level = logging.INFO, #minimum threshold for logging
        format="{levelname}:{name}:{message}",
        style ="{"
        )

    parser = argparse.ArgumentParser(description="Pull HN stories/comments for a date window.")
    parser.add_argument("--exec-date", required=True, help="YYYY-MM-DD, latest day to pull")
    parser.add_argument("--lookback-days", type=int, required=True,
                        help="no. of days to pull, counting back from exec-date (inclusive)")
    args = parser.parse_args()
    initiate_pull(args.exec_date, args.lookback_days)


if __name__ == "__main__":
    main()
