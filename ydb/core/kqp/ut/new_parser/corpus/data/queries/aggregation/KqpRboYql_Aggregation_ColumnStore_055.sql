select
       sum(case when t1.b > 0
            then 1
            else 0 end) as count1,
       sum(case when t1.b < 0
            then 1
            else 0 end) count2 from `/Root/t1` as t1 group by t1.b order by count1, count2;
