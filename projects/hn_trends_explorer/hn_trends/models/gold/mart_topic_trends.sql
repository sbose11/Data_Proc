--This mart will look into the what is trending in Tech the stories being discussed on hacker news
-- Will use a seed csv file that will hold a list of tech keywords and their respective categories 
--and we will match the story title against this keyword list 
--then we will measure for each day - how many times we got a story that has one our keywords 
-- we can then see which tech category is trending in the last week
select  a.dt, 
        dayname(a.dt)day_of_week, 
        isodow(a.dt) day_of_week_num, 
        b.keyword, 
        b.category, 
        count(distinct story_id) as stories_posted_cnt,
        avg(points) as avg_story_points, 
        sum(points) as total_story_points, 
        sum(num_comments) as total_comments
from {{ref('_stg_hn_stories')}} a 
inner join 
     {{ref('tech_keywords')}} b 
on regexp_matches(a.title,  case when b.match_type = 'word' then '\b'|| b.keyword||'\b' else '\b'||b.keyword end , 'i')
where dt >= (select max(dt)from {{ref('_stg_hn_stories')}}) - interval 7 day
group by 1,4,5