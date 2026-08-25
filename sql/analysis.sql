-- 1. Show the latest 20 stored readings
SELECT *
FROM weather_readings
ORDER BY id DESC
LIMIT 20;


-- 2. Check how many readings came from each station
SELECT
    station_id,
    COUNT(*) AS number_of_readings
FROM weather_readings
GROUP BY station_id
ORDER BY station_id;


-- 3. Battery distribution for each station
SELECT
    station_id,
    battery_status,
    COUNT(*) AS count,
    ROUND(
        100.0 * COUNT(*) /
        SUM(COUNT(*))
        OVER (PARTITION BY station_id),
        2
    ) AS percentage
FROM weather_readings
GROUP BY station_id, battery_status
ORDER BY station_id, battery_status;


-- 4. Dropped-message analysis
SELECT
    station_id,
    MIN(sequence_number) AS first_seq,
    MAX(sequence_number) AS last_seq,
    MAX(sequence_number)
        - MIN(sequence_number)
        + 1 AS expected,
    COUNT(DISTINCT sequence_number)
        AS received,
    (
        MAX(sequence_number)
        - MIN(sequence_number)
        + 1
        - COUNT(DISTINCT sequence_number)
    ) AS dropped,
    ROUND(
        100.0 *
        (
            MAX(sequence_number)
            - MIN(sequence_number)
            + 1
            - COUNT(DISTINCT sequence_number)
        )
        /
        (
            MAX(sequence_number)
            - MIN(sequence_number)
            + 1
        ),
        2
    ) AS drop_percentage
FROM weather_readings
GROUP BY station_id
ORDER BY station_id;