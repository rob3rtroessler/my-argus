"""
Curator Gold Table v2 - Flexible Hierarchy Aggregation

DESIGN GOAL:
Create a FLAT aggregation table where each row represents a unique combination
of ALL dimension values. The frontend can then build ANY hierarchy tree by
grouping in any order using d3.group().

PREVIOUS PROBLEM:
v1 pre-computed a FIXED hierarchy path (HS → SL → AutoCat → ...) with 
child_counts_json baked in for the next level. This broke when users wanted 
to reorder dimensions.

NEW APPROACH:
- Single flat table with ALL dimensions
- One row per unique combination of dimension values
- Frontend groups dynamically in any order
- Much simpler, more flexible

EXAMPLE OUTPUT:
| health_system | service_line | automation_cat | case_count | preview_uci_list |
|---------------|--------------|----------------|------------|------------------|
| ACME          | IP           | Automated      | 500        | [uci1, uci2, ...]|
| ACME          | IP           | Manual         | 200        | [uci3, uci4, ...]|
| ACME          | OP           | Automated      | 300        | [uci5, ...]      |

FRONTEND USAGE:
User picks hierarchy [SL, HS, AutoCat]:
  1. d3.group(data, d => d.service_line)  → first level
  2. d3.group(group, d => d.health_system_code)  → second level
  3. d3.group(group, d => d.automation_category)  → third level
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ═══════════════════════════════════════════════════════════════════════════════
# CONFIGURATION
# ═══════════════════════════════════════════════════════════════════════════════

# All dimensions available for hierarchy building
# Users can pick any subset and reorder them
HIERARCHY_DIMS = [
    "health_system_code",
    "service_line", 
    "case_status",
    "automation_category",
    "automation_eligible",
    "fbl_match_status",
    "pre_prediction_process_reason",
    "ml_pipeline_version",
    "flag_fbl_scit_procedures_match",
    "flag_fbl_scit_diagnoses_match"
]

# How many sample UCIs to collect per bucket (for "Explore sample cases")
PREVIEW_SAMPLE_SIZE = 20

# Date filter (only recent data for performance)
MIN_DATE = "2025-01-01"

# ═══════════════════════════════════════════════════════════════════════════════
# LOAD BASE DATA
# ═══════════════════════════════════════════════════════════════════════════════

df_base = spark.table("dev.feedback_loop.silver_fbl_recon_case_summary") \
    .filter(F.col("date_of_service") >= MIN_DATE)

print(f"Base table rows: {df_base.count()}")

# ═══════════════════════════════════════════════════════════════════════════════
# AGGREGATION: One row per unique combination of ALL dimensions
# ═══════════════════════════════════════════════════════════════════════════════

df_aggregated = df_base.groupBy(
    *[F.col(dim) for dim in HIERARCHY_DIMS]
).agg(
    # Core metric: case count
    F.count("*").alias("case_count"),
    
    # Preview samples for "Explore sample cases" (instant, no API call)
    F.slice(
        F.collect_list(F.col("uci").cast("string")), 
        1, PREVIEW_SAMPLE_SIZE
    ).alias("preview_uci_list"),
    
    F.slice(
        F.collect_list(F.col("order_filler_number").cast("string")),
        1, PREVIEW_SAMPLE_SIZE
    ).alias("preview_order_filler_numbers"),
    
    # Min/max dates for filtering UI
    F.min("date_of_service").alias("min_date_of_service"),
    F.max("date_of_service").alias("max_date_of_service"),
    
    # Timestamp
    F.current_timestamp().alias("last_updated")
)

# ═══════════════════════════════════════════════════════════════════════════════
# OPTIONAL: Add top codesets per bucket (for rich tooltips)
# This is expensive, so only do it if you need it
# ═══════════════════════════════════════════════════════════════════════════════

ADD_CODESETS = False  # Set to True if you want codeset info

if ADD_CODESETS:
    # Explode CPT/ICD combinations
    df_with_codesets = df_base.withColumn(
        "cpt_code",
        F.explode(F.coalesce(F.col("procedure_list_cmx_scit"), F.array(F.lit(None))))
    ).withColumn(
        "icd_code", 
        F.explode(F.coalesce(F.col("diagnosis_list_scit"), F.array(F.lit(None))))
    ).filter(
        F.col("cpt_code").isNotNull() & F.col("icd_code").isNotNull()
    )
    
    # Count codesets per bucket
    df_codeset_counts = df_with_codesets.groupBy(
        *[F.col(dim) for dim in HIERARCHY_DIMS],
        F.col("cpt_code"),
        F.col("icd_code")
    ).agg(
        F.count("*").alias("codeset_count")
    )
    
    # Rank and take top 5 per bucket
    window_spec = Window.partitionBy(
        *[F.col(dim) for dim in HIERARCHY_DIMS]
    ).orderBy(F.desc("codeset_count"))
    
    df_top_codesets = df_codeset_counts.withColumn(
        "rank", F.row_number().over(window_spec)
    ).filter(
        F.col("rank") <= 5
    ).groupBy(
        *[F.col(dim) for dim in HIERARCHY_DIMS]
    ).agg(
        F.to_json(
            F.collect_list(
                F.struct(
                    F.col("cpt_code").alias("cpt"),
                    F.col("icd_code").alias("icd"),
                    F.col("codeset_count").alias("count")
                )
            )
        ).alias("top_codesets_json")
    )
    
    # Join codesets to main aggregation
    join_conditions = [df_aggregated[dim] == df_top_codesets[dim] for dim in HIERARCHY_DIMS]
    from functools import reduce
    df_aggregated = df_aggregated.join(
        df_top_codesets,
        on=reduce(lambda x, y: x & y, join_conditions),
        how="left"
    ).select(
        df_aggregated["*"],
        F.coalesce(df_top_codesets["top_codesets_json"], F.lit("[]")).alias("top_codesets_json")
    )
else:
    # No codesets, add empty placeholder
    df_aggregated = df_aggregated.withColumn("top_codesets_json", F.lit("[]"))

# ═══════════════════════════════════════════════════════════════════════════════
# FILTER: Remove rows with NULL dimensions (optional, keeps data cleaner)
# ═══════════════════════════════════════════════════════════════════════════════

# Only keep rows where key dimensions are not null
df_aggregated = df_aggregated.filter(
    F.col("health_system_code").isNotNull() &
    F.col("service_line").isNotNull()
)

# ═══════════════════════════════════════════════════════════════════════════════
# WRITE TO GOLD TABLE
# ═══════════════════════════════════════════════════════════════════════════════

TABLE_NAME = "user_temp.rroessler.gold_argus_curator_hierarchy_v2"

df_aggregated.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TABLE_NAME)

# ═══════════════════════════════════════════════════════════════════════════════
# STATS
# ═══════════════════════════════════════════════════════════════════════════════

final_count = spark.table(TABLE_NAME).count()
total_cases = spark.table(TABLE_NAME).agg(F.sum("case_count")).collect()[0][0]

print(f"""
═══════════════════════════════════════════════════════════════════════════════
CURATOR GOLD TABLE v2 COMPLETE
═══════════════════════════════════════════════════════════════════════════════

Table: {TABLE_NAME}
Rows:  {final_count:,}
Cases: {total_cases:,}

SCHEMA:
{df_aggregated._jdf.schema().treeString()}

SAMPLE:
""")

spark.table(TABLE_NAME).show(5, truncate=50)

# Show dimension cardinality for planning
print("\nDIMENSION CARDINALITY:")
for dim in HIERARCHY_DIMS:
    distinct_count = spark.table(TABLE_NAME).select(dim).distinct().count()
    print(f"  {dim}: {distinct_count:,} unique values")

