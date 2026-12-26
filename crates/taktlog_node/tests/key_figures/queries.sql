-- The forms of real key figures. `{from}`, `{to}`, `{state_from}`, `{days}`, and `{months}` get their
-- values from the test. The test also calculates each result itself.

### average for each month
SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", AVG("temp"::DOUBLE) as "temp" FROM "table_a" WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### average for each hour, with empty hours
SELECT date_bin_gapfill(INTERVAL '1 hour', time, {from}) as "date", AVG("temp"::DOUBLE) as "temp" FROM "table_a" WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### counter difference for each day
WITH pre_binned_deltas AS (
        SELECT
          time,
          LEAD("counter") OVER (ORDER BY time) - "counter" as delta
        FROM "table_a"
        WHERE
          time >= {from} AND time <= {to}
          AND "counter" IS NOT NULL
      ) SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", SUM(delta) as value FROM pre_binned_deltas WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each month
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {months})),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
trapezoids AS (
        SELECT
          time,
          ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) AS area
        FROM ordered_points
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each hour
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT value as time FROM generate_series({from}, {to}, INTERVAL '1 hour')),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
trapezoids AS (
        SELECT
          time,
          ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) AS area
        FROM ordered_points
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_bin_gapfill(INTERVAL '1 hour', time, {from}) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### state duration for each month, no gap above 2 hours
WITH ordered_data AS (
        SELECT
          time,
          "running"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_b"
        WHERE
          time >= ({from} - INTERVAL '1 month')
          AND time <= ({to} + INTERVAL '1 month')
          AND "running" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {months})),
valid_boundary_points AS (
        SELECT bt.time, od.value
        FROM boundary_times bt
        LEFT JOIN ordered_data od
          ON od.time <= bt.time AND bt.time < od.next_time
        WHERE od.value IS NOT NULL
          AND EXTRACT(EPOCH FROM (od.next_time - od.time)) <= 7200
      ),
all_time_series AS (
        SELECT time, value, COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM (
          SELECT time, value FROM ordered_data
          UNION ALL
          SELECT time, value FROM valid_boundary_points
          WHERE time NOT IN (SELECT time FROM ordered_data)
        ) combined
        ORDER BY time
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value > 0.5) THEN
              CASE
                WHEN EXTRACT(EPOCH FROM (next_time - time)) > 7200 THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM all_time_series
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### counter difference for each month in two states
WITH ordered_points AS (
        SELECT
          time,
          "counter"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD("counter"::DOUBLE) OVER (ORDER BY time) AS next_value
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "counter" IS NOT NULL
      ),
state_samples AS (
        SELECT time, "step"::DOUBLE AS state_0, CAST(NULL AS DOUBLE) AS state_1
        FROM "table_a"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("step" IS NOT NULL)
        UNION ALL
        SELECT time, CAST(NULL AS DOUBLE) AS state_0, "running"::DOUBLE AS state_1
        FROM "table_b"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("running" IS NOT NULL)
      ),
points_and_states AS (
        SELECT time, value, next_time, next_value, CAST(NULL AS DOUBLE) AS state_0, CAST(NULL AS DOUBLE) AS state_1, 1 AS is_point
        FROM ordered_points
        UNION ALL
        SELECT
          time,
          CAST(NULL AS DOUBLE) AS value,
          CAST(NULL AS TIMESTAMP) AS next_time,
          CAST(NULL AS DOUBLE) AS next_value,
          state_0, state_1,
          0 AS is_point
        FROM state_samples
      ),
state_runs AS (
        SELECT
          *,
          COUNT(state_0) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_0_run,
          COUNT(state_1) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_1_run
        FROM points_and_states
      ),
points_with_state AS (
        SELECT
          time, value, next_time, next_value,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_0_time)) <= 7200 THEN state_0 END AS state_0,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_1_time)) <= 7200 THEN state_1 END AS state_1
        FROM (
          SELECT
            time, value, next_time, next_value, is_point,
            MAX(state_0) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0,
            MAX(CASE WHEN state_0 IS NOT NULL THEN time END) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0_time,
            MAX(state_1) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1,
            MAX(CASE WHEN state_1 IS NOT NULL THEN time END) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1_time
          FROM state_runs
        ) AS tagged
        WHERE is_point = 1
      ),
pre_binned_deltas AS (
        SELECT
          time,
          CASE WHEN ((state_0 = 11) OR (state_0 = 12)) AND ((state_1 > 0.5)) THEN next_value - value ELSE 0 END AS delta
        FROM points_with_state
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(delta) as value FROM pre_binned_deltas WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each month in two states
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {months})),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
state_samples AS (
        SELECT time, "step"::DOUBLE AS state_0, CAST(NULL AS DOUBLE) AS state_1
        FROM "table_a"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("step" IS NOT NULL)
        UNION ALL
        SELECT time, CAST(NULL AS DOUBLE) AS state_0, "running"::DOUBLE AS state_1
        FROM "table_b"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("running" IS NOT NULL)
      ),
points_and_states AS (
        SELECT time, value, next_time, next_value, CAST(NULL AS DOUBLE) AS state_0, CAST(NULL AS DOUBLE) AS state_1, 1 AS is_point
        FROM ordered_points
        UNION ALL
        SELECT
          time,
          CAST(NULL AS DOUBLE) AS value,
          CAST(NULL AS TIMESTAMP) AS next_time,
          CAST(NULL AS DOUBLE) AS next_value,
          state_0, state_1,
          0 AS is_point
        FROM state_samples
      ),
state_runs AS (
        SELECT
          *,
          COUNT(state_0) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_0_run,
          COUNT(state_1) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_1_run
        FROM points_and_states
      ),
points_with_state AS (
        SELECT
          time, value, next_time, next_value,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_0_time)) <= 7200 THEN state_0 END AS state_0,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_1_time)) <= 7200 THEN state_1 END AS state_1
        FROM (
          SELECT
            time, value, next_time, next_value, is_point,
            MAX(state_0) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0,
            MAX(CASE WHEN state_0 IS NOT NULL THEN time END) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0_time,
            MAX(state_1) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1,
            MAX(CASE WHEN state_1 IS NOT NULL THEN time END) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1_time
          FROM state_runs
        ) AS tagged
        WHERE is_point = 1
      ),
trapezoids AS (
        SELECT
          time,
          CASE WHEN ((state_0 = 11) OR (state_0 = 12)) AND ((state_1 > 0.5)) THEN ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) ELSE 0 END AS area
        FROM points_with_state
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### state duration of the complete range
WITH ordered_data AS (
        SELECT
          time,
          "running"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_b"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "running" IS NOT NULL
        ORDER BY time ASC
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value > 0.5) THEN
              CASE
                WHEN FALSE THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM ordered_data
      ) SELECT {from} as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} ORDER BY "date" ASC

### largest gap
WITH ordered_data AS (
  SELECT
    time,
    LAG(time) OVER (ORDER BY time) as prev_time
  FROM "table_a"
  WHERE time >= {from}
    AND time <= {to}
    AND "counter" IS NOT NULL
),
all_gaps AS (
  -- Gaps between consecutive points
  SELECT EXTRACT(EPOCH FROM (time - prev_time)) * 1000 as gap_ms
  FROM ordered_data
  WHERE prev_time IS NOT NULL
  UNION ALL
  -- Gap from query start to first data point
  SELECT EXTRACT(EPOCH FROM (MIN(time) - {from})) * 1000 as gap_ms
  FROM ordered_data
  UNION ALL
  -- Gap from last data point to query end
  SELECT EXTRACT(EPOCH FROM ({to} - MAX(time))) * 1000 as gap_ms
  FROM ordered_data
)
SELECT
  MAX(gap_ms) as largest_gap_ms,
  (SELECT COUNT(*) FROM ordered_data) as point_count
FROM all_gaps

### average for each day
SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", AVG("temp"::DOUBLE) as "temp" FROM "table_a" WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### maximum for each day
SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", MAX("temp"::DOUBLE) as "temp" FROM "table_a" WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### duration above a limit for each day
WITH ordered_data AS (
        SELECT
          time,
          "temp"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_a"
        WHERE
          time >= ({from} - INTERVAL '1 day')
          AND time <= ({to} + INTERVAL '1 day')
          AND "temp" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {days})),
valid_boundary_points AS (
        SELECT bt.time, od.value
        FROM boundary_times bt
        LEFT JOIN ordered_data od
          ON od.time <= bt.time AND bt.time < od.next_time
        WHERE od.value IS NOT NULL
          AND TRUE
      ),
all_time_series AS (
        SELECT time, value, COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM (
          SELECT time, value FROM ordered_data
          UNION ALL
          SELECT time, value FROM valid_boundary_points
          WHERE time NOT IN (SELECT time FROM ordered_data)
        ) combined
        ORDER BY time
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value > 25) THEN
              CASE
                WHEN FALSE THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM all_time_series
      ) SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### duration above a limit for each day, no gap above 10 minutes
WITH ordered_data AS (
        SELECT
          time,
          "temp"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_a"
        WHERE
          time >= ({from} - INTERVAL '1 day')
          AND time <= ({to} + INTERVAL '1 day')
          AND "temp" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {days})),
valid_boundary_points AS (
        SELECT bt.time, od.value
        FROM boundary_times bt
        LEFT JOIN ordered_data od
          ON od.time <= bt.time AND bt.time < od.next_time
        WHERE od.value IS NOT NULL
          AND EXTRACT(EPOCH FROM (od.next_time - od.time)) <= 600
      ),
all_time_series AS (
        SELECT time, value, COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM (
          SELECT time, value FROM ordered_data
          UNION ALL
          SELECT time, value FROM valid_boundary_points
          WHERE time NOT IN (SELECT time FROM ordered_data)
        ) combined
        ORDER BY time
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value > 25) THEN
              CASE
                WHEN EXTRACT(EPOCH FROM (next_time - time)) > 600 THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM all_time_series
      ) SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### duration above a limit for each hour
WITH ordered_data AS (
        SELECT
          time,
          "temp"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_a"
        WHERE
          time >= ({from} - INTERVAL '1 hour')
          AND time <= ({to} + INTERVAL '1 hour')
          AND "temp" IS NOT NULL
      ),
boundary_times AS (SELECT value as time FROM generate_series({from}, {to}, INTERVAL '1 hour')),
valid_boundary_points AS (
        SELECT bt.time, od.value
        FROM boundary_times bt
        LEFT JOIN ordered_data od
          ON od.time <= bt.time AND bt.time < od.next_time
        WHERE od.value IS NOT NULL
          AND TRUE
      ),
all_time_series AS (
        SELECT time, value, COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM (
          SELECT time, value FROM ordered_data
          UNION ALL
          SELECT time, value FROM valid_boundary_points
          WHERE time NOT IN (SELECT time FROM ordered_data)
        ) combined
        ORDER BY time
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value > 25) THEN
              CASE
                WHEN FALSE THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM all_time_series
      ) SELECT date_bin_gapfill(INTERVAL '1 hour', time, {from}) as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### state duration for each month, six conditions
WITH ordered_data AS (
        SELECT
          time,
          "step"::DOUBLE AS value,
          COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM "table_a"
        WHERE
          time >= ({from} - INTERVAL '1 month')
          AND time <= ({to} + INTERVAL '1 month')
          AND "step" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {months})),
valid_boundary_points AS (
        SELECT bt.time, od.value
        FROM boundary_times bt
        LEFT JOIN ordered_data od
          ON od.time <= bt.time AND bt.time < od.next_time
        WHERE od.value IS NOT NULL
          AND TRUE
      ),
all_time_series AS (
        SELECT time, value, COALESCE(LEAD(time) OVER (ORDER BY time), {to}) as next_time
        FROM (
          SELECT time, value FROM ordered_data
          UNION ALL
          SELECT time, value FROM valid_boundary_points
          WHERE time NOT IN (SELECT time FROM ordered_data)
        ) combined
        ORDER BY time
      ),
durations AS (
        SELECT
          time,
          CASE
            WHEN (value = 11) OR (value = 12) OR (value = 3) OR (value = 4) OR (value = 5) OR (value = 6) THEN
              CASE
                WHEN FALSE THEN 0
                ELSE EXTRACT(EPOCH FROM (next_time - time)) / 3600.0
              END
            ELSE 0
          END AS duration_hours
        FROM all_time_series
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(duration_hours) as value FROM durations WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### counter difference for each month
WITH pre_binned_deltas AS (
        SELECT
          time,
          LEAD("counter") OVER (ORDER BY time) - "counter" as delta
        FROM "table_a"
        WHERE
          time >= {from} AND time <= {to}
          AND "counter" IS NOT NULL
      ) SELECT date_trunc('month', tz(time, 'Europe/Berlin')) as "date", SUM(delta) as value FROM pre_binned_deltas WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each day
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {days})),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
trapezoids AS (
        SELECT
          time,
          ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) AS area
        FROM ordered_points
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each day in two states
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT column1 as time FROM (VALUES {days})),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
state_samples AS (
        SELECT time, "step"::DOUBLE AS state_0, CAST(NULL AS DOUBLE) AS state_1
        FROM "table_a"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("step" IS NOT NULL)
        UNION ALL
        SELECT time, CAST(NULL AS DOUBLE) AS state_0, "running"::DOUBLE AS state_1
        FROM "table_b"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("running" IS NOT NULL)
      ),
points_and_states AS (
        SELECT time, value, next_time, next_value, CAST(NULL AS DOUBLE) AS state_0, CAST(NULL AS DOUBLE) AS state_1, 1 AS is_point
        FROM ordered_points
        UNION ALL
        SELECT
          time,
          CAST(NULL AS DOUBLE) AS value,
          CAST(NULL AS TIMESTAMP) AS next_time,
          CAST(NULL AS DOUBLE) AS next_value,
          state_0, state_1,
          0 AS is_point
        FROM state_samples
      ),
state_runs AS (
        SELECT
          *,
          COUNT(state_0) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_0_run,
          COUNT(state_1) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_1_run
        FROM points_and_states
      ),
points_with_state AS (
        SELECT
          time, value, next_time, next_value,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_0_time)) <= 7200 THEN state_0 END AS state_0,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_1_time)) <= 7200 THEN state_1 END AS state_1
        FROM (
          SELECT
            time, value, next_time, next_value, is_point,
            MAX(state_0) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0,
            MAX(CASE WHEN state_0 IS NOT NULL THEN time END) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0_time,
            MAX(state_1) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1,
            MAX(CASE WHEN state_1 IS NOT NULL THEN time END) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1_time
          FROM state_runs
        ) AS tagged
        WHERE is_point = 1
      ),
trapezoids AS (
        SELECT
          time,
          CASE WHEN ((state_0 = 11) OR (state_0 = 12)) AND ((state_1 > 0.5)) THEN ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) ELSE 0 END AS area
        FROM points_with_state
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_trunc('day', tz(time, 'Europe/Berlin')) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC

### integral for each hour in two states
WITH raw_points AS (
        SELECT
          time,
          "power"::DOUBLE AS value,
          LEAD(time) OVER (ORDER BY time ASC) AS next_raw_time,
          LEAD(time) OVER (ORDER BY time DESC) AS prev_raw_time
        FROM "table_a"
        WHERE
          time >= {from}
          AND time <= {to}
          AND "power" IS NOT NULL
      ),
boundary_times AS (SELECT value as time FROM generate_series({from}, {to}, INTERVAL '1 hour')),
boundary_prev AS (
        SELECT bt.time AS boundary_time, rp.time AS prev_time, rp.value AS prev_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time <= bt.time
          AND (rp.next_raw_time IS NULL OR bt.time < rp.next_raw_time)
      ),
boundary_next AS (
        SELECT bt.time AS boundary_time, rp.time AS next_time, rp.value AS next_value
        FROM boundary_times bt
        LEFT JOIN raw_points rp
          ON rp.time >= bt.time
          AND (rp.prev_raw_time IS NULL OR bt.time > rp.prev_raw_time)
      ),
boundary_points AS (
        SELECT
          bp.boundary_time AS time,
          CASE
            WHEN bp.prev_time IS NULL OR bn.next_time IS NULL THEN NULL
            WHEN bp.prev_time = bn.next_time THEN bp.prev_value
            ELSE bp.prev_value + (
              (bn.next_value - bp.prev_value)
              * EXTRACT(EPOCH FROM (bp.boundary_time - bp.prev_time))
              / NULLIF(EXTRACT(EPOCH FROM (bn.next_time - bp.prev_time)), 0)
            )
          END AS value
        FROM boundary_prev bp
        JOIN boundary_next bn ON bp.boundary_time = bn.boundary_time
      ),
all_points AS (
        SELECT time, value FROM raw_points
        UNION ALL
        SELECT time, value FROM boundary_points
        WHERE value IS NOT NULL
          AND time NOT IN (SELECT time FROM raw_points)
      ),
ordered_points AS (
        SELECT
          time,
          value,
          LEAD(time) OVER (ORDER BY time) AS next_time,
          LEAD(value) OVER (ORDER BY time) AS next_value
        FROM all_points
      ),
state_samples AS (
        SELECT time, "step"::DOUBLE AS state_0, CAST(NULL AS DOUBLE) AS state_1
        FROM "table_a"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("step" IS NOT NULL)
        UNION ALL
        SELECT time, CAST(NULL AS DOUBLE) AS state_0, "running"::DOUBLE AS state_1
        FROM "table_b"
        WHERE
          time >= {state_from}
          AND time <= {to}
          AND ("running" IS NOT NULL)
      ),
points_and_states AS (
        SELECT time, value, next_time, next_value, CAST(NULL AS DOUBLE) AS state_0, CAST(NULL AS DOUBLE) AS state_1, 1 AS is_point
        FROM ordered_points
        UNION ALL
        SELECT
          time,
          CAST(NULL AS DOUBLE) AS value,
          CAST(NULL AS TIMESTAMP) AS next_time,
          CAST(NULL AS DOUBLE) AS next_value,
          state_0, state_1,
          0 AS is_point
        FROM state_samples
      ),
state_runs AS (
        SELECT
          *,
          COUNT(state_0) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_0_run,
          COUNT(state_1) OVER (ORDER BY time, is_point ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS state_1_run
        FROM points_and_states
      ),
points_with_state AS (
        SELECT
          time, value, next_time, next_value,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_0_time)) <= 7200 THEN state_0 END AS state_0,
          CASE WHEN EXTRACT(EPOCH FROM (time - state_1_time)) <= 7200 THEN state_1 END AS state_1
        FROM (
          SELECT
            time, value, next_time, next_value, is_point,
            MAX(state_0) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0,
            MAX(CASE WHEN state_0 IS NOT NULL THEN time END) OVER (PARTITION BY state_0_run ORDER BY time, is_point) AS state_0_time,
            MAX(state_1) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1,
            MAX(CASE WHEN state_1 IS NOT NULL THEN time END) OVER (PARTITION BY state_1_run ORDER BY time, is_point) AS state_1_time
          FROM state_runs
        ) AS tagged
        WHERE is_point = 1
      ),
trapezoids AS (
        SELECT
          time,
          CASE WHEN ((state_0 = 11) OR (state_0 = 12)) AND ((state_1 > 0.5)) THEN ((value + next_value) / 2.0)
            * (EXTRACT(EPOCH FROM (next_time - time)) / 3600) ELSE 0 END AS area
        FROM points_with_state
        WHERE
          next_time IS NOT NULL
          AND time >= {from}
          AND next_time <= {to}
      ) SELECT date_bin_gapfill(INTERVAL '1 hour', time, {from}) as "date", SUM(area) as value FROM trapezoids WHERE time >= {from} AND time < {to} GROUP BY "date" ORDER BY "date" ASC
