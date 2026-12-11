from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.column import Column

BRONZE_TABLE = 'business_lakehouse.bronze.users_streaming'

CRITICAL_EXPECTATIONS = {
    "valid_user_id": """
        user_id IS NOT NULL AND user_id > 0
    """,
    "valid_birth_date_format": """
        _birth_date_parse_error = false
    """,
    "valid_birth_date": """
        birth_date IS NULL
        OR birth_date <= CAST(_ingested_at AS DATE)
    """,
    "valid_ingestion_timestamp": """
        _ingested_at IS NOT NULL
    """
}


NON_CRITICAL_EXPECTATIONS = {
    "first_name_completeness": "first_name IS NOT NULL",
    "last_name_completeness": "last_name IS NOT NULL",
    "birth_date_completeness": "birth_date IS NOT NULL",
    "gender_completeness": "gender IS NOT NULL",
    "country_completeness": "country IS NOT NULL",
    "city_completeness": "city IS NOT NULL",
    "role_completeness": "role IS NOT NULL"
}

ALL_EXPECTATIONS = {
    **CRITICAL_EXPECTATIONS,
    **NON_CRITICAL_EXPECTATIONS
}

CRITICAL_CONDITION = " AND ".join(
    f"({condition})"
    for condition in CRITICAL_EXPECTATIONS.values()
)

STRING_COLUMNS = [
    "first_name",
    "last_name",
    "gender",
    "city",
    "state",
    "state_code",
    "country",
    "postal_code",
    "company_name",
    "company_department",
    "company_title",
    "role"
]

HISTORY_COLUMNS = [
    "city",
    "state",
    "state_code",
    "country",
    "postal_code",
    "company_name",
    "company_department",
    "company_title",
    "role"
]

def normalize_string(column: Column) -> Column:
    """Trim whitespace and convert empty strings to NULL."""

    trimmed = F.trim(column)

    return (
        F.when(
            trimmed == "",
            F.lit(None).cast("string")
        )
        .otherwise(trimmed)
    )

@dp.table(
    name="users_cleaned",
    comment="Normalized user records with data quality indicators."
)

@dp.expect_all(ALL_EXPECTATIONS)
def users_cleaned():

    df = (
        spark.readStream.table(BRONZE_TABLE)
        .withColumn('user', F.explode('users'))
        .select(
            "user.*",
            "_ingested_at",
            "_source_file"
        )
    )

    df = df.select(
        F.col("id").alias("user_id"),
        F.col("firstName").alias("first_name"),
        F.col("lastName").alias("last_name"),
        F.col("gender"),

        F.expr("try_cast(birthDate AS DATE)").alias("birth_date"),
        (
            F.col("birthDate").isNotNull()
            & F.expr("try_cast(birthDate AS DATE)").isNull()
        ).alias("_birth_date_parse_error"),

        # Address
        F.col("address.city").alias("city"),
        F.col("address.state").alias("state"),
        F.col("address.stateCode").alias("state_code"),
        F.col("address.country").alias("country"),
        F.col("address.postalCode").alias("postal_code"),

        # Company
        F.col("company.name").alias("company_name"),
        F.col("company.department").alias("company_department"),
        F.col("company.title").alias("company_title"),

        F.col("role"),

        # Metadata
        F.col("_ingested_at"),
        F.col("_source_file")
    )

    df = df.withColumns({
        c: normalize_string(F.col(c))
        for c in STRING_COLUMNS
    })

    df = df.withColumns({
        "gender": F.lower(F.col("gender")),
        "role": F.lower(F.col("role")),
        "state_code": F.upper(F.col("state_code"))
    })

    return df.withColumn(
        "_is_valid",
        F.coalesce(F.expr(CRITICAL_CONDITION), F.lit(False))
    )

@dp.table(
    name="users_changes",
    comment="Validated user records for downstream CDC processing."
)
def users_changes():

    return (
        spark.readStream.table("users_cleaned")
        .filter(F.col("_is_valid"))
        .drop("_is_valid", "_birth_date_parse_error")
    )

@dp.table(
    name="users_quarantine",
    comment="User records violating critical data quality expectations."
)
def users_quarantine():

    return (
        spark.readStream.table("users_cleaned")
        .filter(~F.col("_is_valid"))
        .withColumn("_quarantine_timestamp", F.current_timestamp() )
    )

dp.create_streaming_table(
    name="users",
    comment="User dimension with SCD Type 2 history for selected business attributes."
)

dp.create_auto_cdc_flow(
    target="users",
    source="users_changes",
    keys=["user_id"],
    sequence_by=F.col("_ingested_at"),
    stored_as_scd_type=2,
    track_history_column_list=HISTORY_COLUMNS
)
















