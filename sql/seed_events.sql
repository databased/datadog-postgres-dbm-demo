-- Seeds 500 events spread randomly across the last 24 hours.
-- Run before make bad-actor to ensure a realistic scan volume for the DBM demo.
-- At ~700 rows total (500 seeded + ~200 from consumer), the sequential scan
-- latency will be clearly visible in Datadog DBM Query Metrics.
INSERT INTO events (event_type, user_id, order_id, amount, event_timestamp)
SELECT
    (ARRAY['order.placed','payment.processed','cart.abandoned','order.shipped'])[1 + (random()*3)::int],
    (1000 + random()*8999)::int,
    (100000 + random()*899999)::int,
    round((10 + random()*490)::numeric, 2),
    NOW() - (random() * interval '24 hours')
FROM generate_series(1, 500);
