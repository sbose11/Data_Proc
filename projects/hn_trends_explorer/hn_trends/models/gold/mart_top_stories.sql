-- we want to build a mart to hold top 3 stories for each day for last 14 days. ( 2weeks worth of data)
-- to identify top story - 
--    we can rely on the points earned by a story -> this reflects the general acceptance of the story by the community (upvotes etc).
--    Making it to front page is also an important factor. (story pts per hour matter more than overall points) 
--        if a story steadily adds points in the first few hrs, it has a stong shot at front page
--    we can also look at the comments cnt for a story to see engagement and 
--    also give relevance to the number of people commenting (to avoid comment threads where just few people are conversing)
-- how can we combine all these factors and come up with a formula to help rank them? 
-- give more weightage too score then front page visbility and then the no of comments. 
--  60% weigtage to score, 5% to front page visibiltiy, 20% to num of unique ppl commenting and 15% to num of comments
--The scores will be normalized using natural log to compress the skew, handle zeros safely and approximate small relative change.
-- we then calculate the percent ranks to bring the numbers in the same range (0.0 to 1.0) and then apply the weights to them and then calculate the cumulative score across all these 4 areas
-- We rank the stories based on the weighted score and pick up the top 3 stories for each day. 

with base as 
(select a.dt, 
        a.story_id, 
        title, 
        author, 
        url, 
        points, 
        num_comments, 
        coalesce(front_page, false) as is_front_page, 
        count(distinct comment_author)unq_commenters_cnt
 from {{ref('_stg_hn_stories')}} a left join 
      {{ ref('_stg_hn_comments')}} b on 
      (a.story_id = b.story_id and 
       a.dt = b.dt   
      )
 where a.dt > (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 14 day 
 group by a.dt, a.story_id, a.title, a.author, a.url, a.points, a.num_comments, a.front_page 
), 
normalize_skew_1 as 
(
  select *, 
         ln(1+ coalesce(points, 0)) as log_stry_pts, 
         ln(1+ coalesce(num_comments,0))as log_num_cmts, 
         ln(1+ coalesce(unq_commenters_cnt,0)) as log_unq_cmtrs_cnt
  from base
), 
normalize_skew_2 as 
(
    select *, 
           percent_rank()over(partition by dt order by log_stry_pts asc ) as n_stry_pts, 
           percent_rank()over(partition by dt order by log_num_cmts asc) as n_num_cmt, 
           percent_rank()over(partition by dt order by log_unq_cmtrs_cnt) as n_cmtrs_cnt, 
           case when is_front_page then 1 else 0 end n_front_page
    from normalize_skew_1
)
select dt, 
       story_id, 
       title, 
       url, 
       author, 
       points, 
       unq_commenters_cnt, 
       is_front_page, 
       num_comments, 
    
       round((0.60*n_stry_pts + 0.20*n_cmtrs_cnt + 0.15 * n_num_cmt + 0.05*n_front_page),4) as composite_trend_score
from normalize_skew_2
qualify dense_rank()over(partition by dt order by composite_trend_score desc) <= 3