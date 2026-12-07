-- this mart will track for the last 30 days -> what are the most popular posting times 
-- By hour of the day it will store the num of stories posted, median story points, front page rate 
select 
       dayname( date_trunc( 'day',story_created_at_ts)) day_of_week, 
       date_part('hour', story_created_at_ts) hour_of_day_utc, 
       count(distinct story_id) as stories_posted, 
       round(avg(points),4)median_story_points,
       sum(case when front_page then 1 else 0 end) on_front_page_cnt, 
       round((on_front_page_cnt/stories_posted)* 100,3) as front_page_rate
from {{ref("_stg_hn_stories")}}
where dt between current_date -30  and current_date 
group by 1,2
order by 1,2


