--This mart will hold the summary for every day (going back to 3 months) 
-- for each day - number of stries posted, number of comments all total, average points, number of unique commentors, num of unique people posting stories, 
-- and the how many stories made it to front page, ask_hn and show hn counts. 

-- i don't think front_page counts and front page rate here are a good indicator. because if we pull data daily on a schedule
-- then this mart will be updated daily and on a daily run, the plan is to pull last 3 days worth of data - to capture the comments and story pts on a story (so that we get a settled vaue)
-- in that case only the last day pulled will show a high number for front page stories and front page rate. 
-- so I think we can drop those columns from this mart- they do not add anything, 

with comment_conv_stats as 
(

    select story_id,max(depth)conversation_depth
    from {{ref('_stg_hn_comments')}}
    group by story_id
), 
daily_commenters as
(
    select dt, count(distinct comment_author) daily_unq_commenters
    from {{ref('_stg_hn_comments')}}
    group by dt
)
select a.dt, 
       count(a.story_id)as total_stories, 
       count(distinct a.author) as unq_story_authors, 
       round(avg(a.points),2) as avg_story_pts, 
       sum(a.num_comments) as total_num_of_comments, 
       c.daily_unq_commenters as unique_commenters, 
       round(avg(conversation_depth),2) as avg_Conversation_depth, 
       max(conversation_depth) as comment_thread_max_depth, 
       sum(case when ask_hn then 1 else 0 end) as total_ask_hn_cnts, 
       sum(Case when show_hn then 1 else 0 end) as total_show_hn_cnts
       --sum(case when front_page then 1 else 0 end) as total_front_page_stories, 
       --round((total_front_page_stories/total_stories)*100,2) as front_page_rate

from {{ref('_stg_hn_stories')}} a 
left join 
     comment_conv_stats b on (a.story_id = b.story_id) 
left join 
      daily_commenters c on (a.dt = c.dt)
where a.dt >= (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 90 days
group by a.dt, c.daily_unq_commenters