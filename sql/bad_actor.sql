-- Bad actor query: full table scan with aggregation, no index on consumed_at.
-- Run this while consumer is inserting events to generate DBM slow-query signal.
-- Datadog DBM will surface this query by latency and show the table scan in the explain plan.
SELECT
    event_type,
    COUNT(*)                        AS event_count,
    SUM(amount)::NUMERIC(12, 2)     AS total_amount,
    AVG(amount)::NUMERIC(10, 4)     AS avg_amount,
    MIN(consumed_at)                AS first_seen,
    MAX(consumed_at)                AS last_seen
FROM events
WHERE consumed_at >= NOW() - INTERVAL '24 hours'
GROUP BY event_type
ORDER BY total_amount DESC;
