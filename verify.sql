SET time_zone = '+00:00';
USE olympic_dataset;

-- Number of updates and microbatches received by MySQL.
SELECT batch_id, COUNT(*) AS aggregate_updates
FROM athlete_avg_stats GROUP BY batch_id ORDER BY batch_id;

-- Latest cumulative version of each key, not an average of batch averages.
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY sport, medal, sex, country_noc ORDER BY batch_id DESC
  ) AS rn FROM athlete_avg_stats
)
SELECT sport, medal, sex, country_noc,
       ROUND(avg_height, 3) AS avg_height,
       ROUND(avg_weight, 3) AS avg_weight,
       event_count, timestamp, batch_id
FROM ranked WHERE rn = 1
ORDER BY sport, medal, sex, country_noc LIMIT 10;
