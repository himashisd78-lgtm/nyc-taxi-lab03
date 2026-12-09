BEGIN;

WITH batch_events AS (
    SELECT
        event_id,
        btrim(op) AS op,
        customer_id,
        city,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY event_id DESC) AS rn
    FROM cdc_demo.change_log
    WHERE event_id > (SELECT last_event_id FROM cdc_demo.checkpoint WHERE singleton)
),
latest_per_customer AS (
    SELECT DISTINCT ON (customer_id)
        customer_id,
        op,
        city
    FROM batch_events
    ORDER BY customer_id, event_id DESC
),
deleted_customers AS (
    DELETE FROM cdc_demo.target_customers t
    USING latest_per_customer l
    WHERE t.customer_id = l.customer_id
      AND l.op = 'D'
    RETURNING t.customer_id
),
upserted_customers AS (
    INSERT INTO cdc_demo.target_customers (customer_id, city)
    SELECT customer_id, city
    FROM latest_per_customer
    WHERE op IN ('I', 'U')
    ON CONFLICT (customer_id) DO UPDATE
    SET city = EXCLUDED.city
    RETURNING customer_id
),
max_processed AS (
    SELECT COALESCE(MAX(event_id), (SELECT last_event_id FROM cdc_demo.checkpoint WHERE singleton)) AS new_last_id
    FROM batch_events
)
UPDATE cdc_demo.checkpoint
SET last_event_id = (SELECT new_last_id FROM max_processed)
WHERE singleton;

COMMIT;