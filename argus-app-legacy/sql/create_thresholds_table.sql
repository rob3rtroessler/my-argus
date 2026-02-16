CREATE OR REPLACE TABLE dev.argus.gold_thresholds AS
-- 1) Thresholds rolled up by version (your Option A, kept as arrays)
WITH thresholds_per_version AS (
  SELECT 
      health_system,
      service_line,
      category, 
      threshold_version, 
      pipeline_version, 
      collect_list(target)    AS targets,
      collect_list(threshold) AS thresholds
  FROM prod.ml.gold_thresholds_v3 
  WHERE health_system = 'UCOHS'
  GROUP BY health_system, service_line, category, threshold_version, pipeline_version
),

thresholds_agg AS (
  SELECT
      health_system,
      service_line,
      category,
      collect_list(
        named_struct(
          'threshold_version', threshold_version,
          'pipeline_version',  pipeline_version,
          'targets',           targets,
          'thresholds',        thresholds
        )
      ) AS thresholds_by_version
  FROM thresholds_per_version
  GROUP BY health_system, service_line, category
),

-- 2) Application targets from dictionaries (union of the 3 service lines)

application_targets_raw AS (
  -- Radiology
  SELECT
    health_system_code                         AS health_system,
    'Radiology'                                AS service_line,
    defn.`Tenant Code`                         AS tenant,
    defn.`Category`                            AS category,
    defn.`Label Type`                          AS action,
    defn.`ML Version`                          AS ml_version,
    defn.`Threshold`                           AS target
  FROM prod.dictionariesservice.view_dictionaries defn
  WHERE defn.`ML Version` = 'v5-rad'
    AND dictionary = 'Radiology ML Automation Thresholds'

  UNION ALL

  -- Pathology
  SELECT
    health_system_code                         AS health_system,
    'Pathology'                                AS service_line,
    defn.`Tenant Code`                         AS tenant,
    defn.`Category`                            AS category,
    defn.`Label Type`                          AS action,
    defn.`ML Version`                          AS ml_version,
    defn.`Threshold`                           AS target
  FROM prod.dictionariesservice.view_dictionaries defn
  WHERE defn.`ML Version` = 'v4-path'
    AND dictionary = 'Pathology ML Automation Thresholds'

  UNION ALL

  -- Surgery
  SELECT
    health_system_code                         AS health_system,
    'Surgery'                                  AS service_line,
    defn.`Tenant Code`                         AS tenant,
    defn.`Category`                            AS category,
    defn.`Label Type`                          AS action,
    defn.`ML Version`                          AS ml_version,
    defn.`Target Acceptability`                AS target
  FROM prod.dictionariesservice.view_dictionaries defn
  WHERE defn.`ML Version` = 'v4-pxsx'
    AND health_system_code = 'UCOHS'
    AND dictionary = 'Surgery ML Automation Thresholds'
),

-- Aggregate application targets per (hs, sl, category) too
application_targets_agg AS (
  SELECT
    health_system,
    service_line,
    category,
    collect_list(
      named_struct(
        'tenant',     tenant,
        'action',     action,
        'ml_version', ml_version,
        'target',     target
      )
    ) AS application_targets
  FROM application_targets_raw
  GROUP BY health_system, service_line, category
)

-- 3) Final joined JSON struct

SELECT
  t.health_system,
  t.service_line,
  t.category,
  to_json(
    named_struct(
      'thresholds_by_version', t.thresholds_by_version,
      'application_targets',   coalesce(a.application_targets, array())
    )
  ) AS thresholds_struct
FROM thresholds_agg t
LEFT JOIN application_targets_agg a
  ON  t.health_system = a.health_system
  AND t.service_line  = a.service_line
  AND t.category      = a.category;


-- RETURNS:
-- {
--   "thresholds_by_version": [
--     {
--       "threshold_version": "v3.2",
--       "pipeline_version": "v5.5.2-rad",
--       "targets": [...],
--       "thresholds": [...]
--     },
--     ...
--   ],
--   "application_targets": [
--     {
--       "tenant": "UCOH",
--       "action": "ICD",
--       "ml_version": "v4-pxsx",
--       "target": 0.9
--     }
--   ]
-- }