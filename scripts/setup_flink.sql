-- =============================================================================
-- Flink SQL Setup for AI Trading Assistant
-- =============================================================================
-- Run these statements in the Confluent Cloud Flink SQL shell:
--
--   confluent flink shell --compute-pool <pool-id> --environment <env-id>
--
-- Run each statement one at a time in order.
-- =============================================================================

-- Step 0: Set context (replace with your actual catalog/database names)
-- USE CATALOG `<your-environment-name>`;
-- USE `<your-cluster-name>`;

-- =============================================================================
-- Step 1: SKIP — market.bars schema registered via Schema Registry UI
-- =============================================================================
-- The table auto-maps from the topic + registered JSON schema.
-- Verify with: SHOW TABLES; SELECT * FROM `market.bars` LIMIT 5;

-- =============================================================================
-- Step 2: Create the output table — market.indicators
-- =============================================================================
-- Drop first if recreating: DROP TABLE IF EXISTS `market.indicators`;

CREATE TABLE `market.indicators` (
    `symbol`        STRING,
    `timestamp`     STRING,
    `close`         DOUBLE,
    `volume`        DOUBLE,
    `vwap`          DOUBLE,
    `sma_20`        DOUBLE,
    `rolling_high`  DOUBLE,
    `rolling_low`   DOUBLE,
    `avg_volume`    DOUBLE,
    `volume_spike`  BOOLEAN
);

-- =============================================================================
-- Step 3: Compute indicators directly from market.bars (append-only)
-- =============================================================================
-- All indicators use aggregate OVER functions with a single 20-row window.

INSERT INTO `market.indicators`
SELECT
  `symbol`,
  `timestamp`,
  `close`,
  `volume`,
  `vwap`,
  AVG(`close`)  OVER w20 AS `sma_20`,
  MAX(`high`)   OVER w20 AS `rolling_high`,
  MIN(`low`)    OVER w20 AS `rolling_low`,
  AVG(`volume`) OVER w20 AS `avg_volume`,
  CASE WHEN `volume` > 2.0 * AVG(`volume`) OVER w20 THEN TRUE ELSE FALSE END AS `volume_spike`
FROM `market.bars`
WINDOW w20 AS (
  PARTITION BY `symbol`
  ORDER BY $rowtime
  ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
);

-- =============================================================================
-- Step 4: Create OpenAI model connection
-- =============================================================================
-- First, create the connection in Confluent Cloud UI:
--   Environments > your-env > Flink > Connections > Add Connection
--   Type: OpenAI, provide your API key
-- Then create the model:

CREATE MODEL `trading_llm`
INPUT (text STRING)
OUTPUT (response STRING)
WITH (
  'openai.connection' = 'openai-connection',
  'openai.model_version' = 'gpt-4o',
  'openai.system_prompt' = 'You are a concise trading signal generator. Given market indicators, respond with a JSON object: {"action": "buy" or "sell" or "hold", "confidence": 0.0-1.0, "reasoning": "one sentence"}. Only respond with JSON.'
);

-- =============================================================================
-- Step 5: ML_PREDICT — generate LLM trading signals on every indicator row
-- =============================================================================
-- Drop first if recreating: DROP TABLE IF EXISTS `market.signals`;

CREATE TABLE `market.signals` (
    `symbol`        STRING,
    `timestamp`     STRING,
    `close`         DOUBLE,
    `sma_20`        DOUBLE,
    `volume_spike`  BOOLEAN,
    `llm_signal`    STRING
);

INSERT INTO `market.signals`
SELECT
  `symbol`,
  `timestamp`,
  `close`,
  `sma_20`,
  `volume_spike`,
  ML_PREDICT('trading_llm', CONCAT(
    'Symbol: ', `symbol`,
    ' | Close: ', CAST(`close` AS STRING),
    ' | SMA20: ', CAST(`sma_20` AS STRING),
    ' | VWAP: ', CAST(COALESCE(`vwap`, 0.0) AS STRING),
    ' | Volume: ', CAST(`volume` AS STRING),
    ' | AvgVol: ', CAST(`avg_volume` AS STRING),
    ' | VolSpike: ', CAST(`volume_spike` AS STRING),
    ' | RollingHigh: ', CAST(`rolling_high` AS STRING),
    ' | RollingLow: ', CAST(`rolling_low` AS STRING)
  )) AS `llm_signal`
FROM `market.indicators`;

-- =============================================================================
-- Step 6: Anomaly detection on price movements
-- =============================================================================
-- Drop first if recreating: DROP TABLE IF EXISTS `market.anomalies`;

CREATE TABLE `market.anomalies` (
    `symbol`           STRING,
    `window_start`     TIMESTAMP(3),
    `window_end`       TIMESTAMP(3),
    `avg_close`        DOUBLE,
    `is_anomaly`       BOOLEAN,
    `anomaly_score`    DOUBLE
);

INSERT INTO `market.anomalies`
SELECT
  `symbol`,
  window_start,
  window_end,
  avg_close,
  is_anomaly,
  anomaly_score
FROM (
  SELECT
    `symbol`,
    window_start,
    window_end,
    AVG(`close`) AS avg_close
  FROM TABLE(
    TUMBLE(TABLE `market.bars`, DESCRIPTOR($rowtime), INTERVAL '5' MINUTES)
  )
  GROUP BY `symbol`, window_start, window_end
)
CROSS JOIN LATERAL TABLE(
  ML_DETECT_ANOMALIES(
    TABLE tumbled_prices,
    DESCRIPTOR(avg_close),
    DESCRIPTOR(window_end)
  )
) AS anomaly(is_anomaly, anomaly_score);

-- =============================================================================
-- Step 7: CREATE AGENT — autonomous trading signal agent
-- =============================================================================
-- This is the flagship Confluent Intelligence feature.
-- The agent processes market indicators and generates trading recommendations.

CREATE AGENT `trading_agent`
USING MODEL `trading_llm`
USING PROMPT 'You are an AI day trading assistant. Analyze the technical
indicators provided for each stock. Consider:
- Price vs SMA-20 (above = bullish, below = bearish)
- Volume spikes (unusual activity)
- Price position within rolling high/low range
- VWAP relationship
Respond with JSON: {"action": "buy|sell|hold", "confidence": 0.0-1.0, "reasoning": "brief explanation"}'
WITH (
  'max_iterations' = '3'
);

-- Run the agent on volume spike events (high-signal moments)
CREATE TABLE `agent.signals` AS
SELECT
  `symbol`,
  `timestamp`,
  `close`,
  `sma_20`,
  `volume_spike`,
  agent_result.*
FROM `market.indicators`,
LATERAL TABLE(
  AI_RUN_AGENT(
    'trading_agent',
    CONCAT(
      'Analyze ', `symbol`, ' at ', `timestamp`,
      ' | Close: ', CAST(`close` AS STRING),
      ' | SMA20: ', CAST(`sma_20` AS STRING),
      ' | VWAP: ', CAST(COALESCE(`vwap`, 0.0) AS STRING),
      ' | Volume: ', CAST(`volume` AS STRING),
      ' | AvgVol: ', CAST(`avg_volume` AS STRING),
      ' | VolSpike: ', CAST(`volume_spike` AS STRING),
      ' | High20: ', CAST(`rolling_high` AS STRING),
      ' | Low20: ', CAST(`rolling_low` AS STRING)
    )
  )
) AS agent_result
WHERE `volume_spike` = TRUE;
