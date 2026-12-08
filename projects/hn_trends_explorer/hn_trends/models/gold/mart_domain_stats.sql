--this mart will hold the url details
-- For the last 90 days, which are the urls from which we are getting our news
-- we will pull only those urls in the mart that have atleast 10 comments and story points of above 10 (so should have some engagement) 

with comment_dtls as 
(

    select story_id, count(distinct comment_author)unq_cmt_authors, max(depth)conversation_depth
    from {{ref('_stg_hn_comments')}}
    group by story_id 
)
select regexp_extract(a.url, 'http[s]?://[^/]+', 0)  as root_story_url, 
       count(a.story_id)as total_stories, 
       count(distinct a.author) as unq_story_authors, 
       round(avg(a.points),2) as avg_story_pts, 
       sum(a.num_comments) as total_num_of_comments, 
       sum(b.unq_cmt_authors) as unique_commenters, 
       round(avg(conversation_depth),2) as avg_conversation_depth, 
       max(conversation_depth) as comment_thread_max_depth, 
       sum(case when ask_hn then 1 else 0 end) as total_ask_hn_cnts, 
       sum(Case when show_hn then 1 else 0 end) as total_show_hn_cnts, 
       sum(case when front_page then 1 else 0 end) as total_front_page_stories, 
       round((total_front_page_stories/total_stories)*100,2) as front_page_rate

from {{ref('_stg_hn_stories')}} a 
left join 
     comment_dtls b on (a.story_id = b.story_id) 
where dt >= (select max(dt) from {{ref('_stg_hn_stories')}}) - interval 90 days
and points > 10 
and num_comments >= 10
and url is not null
group by root_story_url