--this mart will hold the url details
-- For the last 90 days, which are the urls from which we are getting our news

with comment_dtls as 
(

    select a.story_id, max(depth)conversation_depth
    from {{ref('_stg_hn_comments')}} a,
         {{ref('_stg_hn_stories')}} b 
    where a.story_id = b.story_id 
    and b.dt >= (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 90 days
    group by a.story_id 
),
commenters as 
(
    --we don't want to count by story_id because that will inflate the counts 
    select regexp_extract(b.url,'^https?://(?:www\.)?([^/:?#]+)', 1)  root_url,
           count(distinct comment_author)unq_cmt_authors
    from {{ref('_stg_hn_comments')}} a, 
         {{ref('_stg_hn_stories')}} b 
    where a.story_id = b.story_id 
    and b.dt >= (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 90 days
    group by 1
), 
domain_stats as 
(
select regexp_extract(a.url,'^https?://(?:www\.)?([^/:?#]+)', 1)  as story_domain, 
       count(a.story_id)as total_stories, 
       count(distinct a.author) as unq_story_authors, 
       round(avg(a.points),2) as avg_story_pts, 
       sum(a.num_comments) as total_num_of_comments, 
       --sum(c.unq_cmt_authors) as unique_commenters, 
       round(avg(conversation_depth),2) as avg_conversation_depth, 
       max(conversation_depth) as comment_thread_max_depth, 
       --sum(case when ask_hn then 1 else 0 end) as total_ask_hn_cnts, (since we are ecluding null urls , this column will be always null)
       sum(Case when show_hn then 1 else 0 end) as total_show_hn_cnts
       
from {{ref('_stg_hn_stories')}} a 
left join 
     comment_dtls b on (a.story_id = b.story_id) 
where dt >= (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 90 days
--and points > 10 
--and num_comments >= 10
and url is not null
group by story_domain
) 
select ds.*, 
       unq_cmt_authors  as  unique_commenters
from domain_stats ds 
left join 
     commenters cmtrs on (cmtrs.root_url = ds.story_domain)
