-- this mart will track for the last 30 days -> what are the most popular posting times 
-- By weekday * hour of the day, it will store the num of stories posted, median story points
select 
       dayname(story_created_at_ts) as day_of_week, 
       isodow(story_created_at_ts) as day_of_week_num, 
       date_part('hour', story_created_at_ts) as hour_of_day_utc, 
       count(distinct story_id) as stories_posted, 
       round(median(points),4)median_story_points,
       round(avg(points), 2)  as avg_story_points
from {{ref("_stg_hn_stories")}}
where dt > (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 30 day 
group by 1,2,3



