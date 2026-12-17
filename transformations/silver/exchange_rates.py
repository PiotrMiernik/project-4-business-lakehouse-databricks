from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Configuration

BRONZE_TABLE = "business_lakehouse.bronze.exchange_rates_streaming"

# Data Quality Rules

DQ_RULES = {
    "valid_date":
        "date IS NOT NULL",

    "valid_date_range":
        "date BETWEEN DATE '1999-01-01' AND current_date()",

    "valid_currency":
        "currency IS NOT NULL "
        "AND currency RLIKE '^[A-Z]{3}$'",

    "valid_rate":
        "rate IS NOT NULL AND rate > 0",

    "valid_ingestion_timestamp":
        "_ingested_at IS NOT NULL",

    "valid_source_file":
        "_source_file IS NOT NULL "
        "AND length(trim(_source_file)) > 0",

    "no_rescued_data":
        "_rescued_data IS NULL"
}


# Combined validation condition.
# COALESCE ensures that NULL conditions are treated as invalid.

VALID_CONDITION = " AND ".join(
    f"COALESCE(({rule}), FALSE)"
    for rule in DQ_RULES.values()
)


# 1. Cleaned Streaming Table

@dp.table(
    name="exchange_rates_cleaned",
    comment=(
        "Flattened and standardized historical exchange rates "
        "from Bronze XML data."
    )
)
def exchange_rates_cleaned():

    return (
        spark.readStream.table(BRONZE_TABLE)

        # Flatten the outer array containing historical dates.
        .withColumn(
            "date_cube",
            F.explode_outer("Cube")
        )

        # Flatten the inner array containing currency rates.
        .withColumn(
            "currency_cube",
            F.explode_outer("date_cube.Cube")
        )

        # Select and standardize business and technical columns.
        .select(
            F.col("date_cube._time")
                .cast("date")
                .alias("date"),

            F.upper(
                F.trim(F.col("currency_cube._currency"))
            ).alias("currency"),

            F.expr(
                "try_cast(currency_cube._rate AS DECIMAL(20,8))"
            ).alias("rate"),

            F.col("_ingested_at"),
            F.col("_source_file"),
            F.col("_rescued_data")
        )
    )


# 2. Validated Temporary View

@dp.temporary_view(
    name="exchange_rates_validated"
)
@dp.expect_all(DQ_RULES)
def exchange_rates_validated():

    return (
        spark.readStream.table("exchange_rates_cleaned")

        # Mark each record as valid or invalid.
        .withColumn(
            "_is_valid",
            F.expr(VALID_CONDITION)
        )
    )


# 3. Quarantine Streaming Table

@dp.table(
    name="exchange_rates_quarantine",
    comment=(
        "Exchange rate records that failed "
        "one or more data quality rules."
    )
)
def exchange_rates_quarantine():

    return (
        spark.readStream.table("exchange_rates_validated")

        # Keep invalid records.
        .filter(~F.col("_is_valid"))

        # Identify all failed data quality rules.
        .withColumn(
            "_failed_rules",
            F.filter(
                F.array(
                    *[
                        F.when(
                            ~F.coalesce(
                                F.expr(rule),
                                F.lit(False)
                            ),
                            F.lit(rule_name)
                        )
                        for rule_name, rule in DQ_RULES.items()
                    ]
                ),
                lambda rule: rule.isNotNull()
            )
        )

        .withColumn(
            "_quarantined_at",
            F.current_timestamp()
        )

        .drop("_is_valid")
    )


# 4. Valid Records Temporary View

@dp.temporary_view(
    name="exchange_rates_valid"
)
def exchange_rates_valid():

    return (
        spark.readStream.table("exchange_rates_validated")

        # Keep only records that passed all expectations.
        .filter(F.col("_is_valid"))

        # Remove intermediate validation columns.
        .drop(
            "_is_valid",
            "_rescued_data"
        )
    )


# 5. Target Silver Streaming Table

dp.create_streaming_table(
    name="exchange_rates",
    comment=(
        "Validated historical exchange rates against EUR. "
        "One current record per date and currency. "
        "Maintained using AUTO CDC SCD Type 1."
    )
)


# 6. AUTO CDC Flow - SCD Type 1

dp.create_auto_cdc_flow(
    target="exchange_rates",
    source="exchange_rates_valid",

    keys=[
        "date",
        "currency"
    ],

    sequence_by=F.struct(
        "_ingested_at",
        "_source_file"
    ),

    stored_as_scd_type=1
)