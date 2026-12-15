from pyspark import pipelines as dp
from pyspark.sql import functions as F


# CONFIGURATION

SOURCE_TABLE = "business_lakehouse.bronze.orders_streaming"

# DATA QUALITY RULES

ORDER_RULES = {
    "valid_order_id":
        "order_id IS NOT NULL AND order_id <> ''",

    "valid_customer_id":
        "customer_id IS NOT NULL AND customer_id > 0",

    "valid_order_timestamp":
        "order_timestamp IS NOT NULL",

    "valid_currency":
        "currency RLIKE '^[A-Z]{3}$'",

    "valid_status":
        "status IS NOT NULL AND status <> ''",

    "valid_total":
        "total >= 0",

    "valid_discounted_total":
        "discounted_total BETWEEN 0 AND total",

    "valid_total_products":
        "total_products > 0",

    "valid_total_quantity":
        "total_quantity >= total_products",

    "valid_items":
        "items IS NOT NULL AND size(items) > 0",

    "valid_order_items": """
        forall(
            items,
            item ->
                item IS NOT NULL
                AND item.product_id > 0
                AND item.quantity > 0
                AND item.unit_price >= 0
                AND item.discount_percentage BETWEEN 0 AND 100
                AND item.total >= 0
                AND item.discounted_total BETWEEN 0 AND item.total
        )
    """
}


# Treat both FALSE and NULL as failed validation.
VALID_ORDER_CONDITION = " AND ".join(
    f"coalesce(({rule}), false)"
    for rule in ORDER_RULES.values()
)


# 1. CLEAN AND FLATTEN ORDERS

@dp.table(
    name="orders_cleaned",
    comment="Flattened and standardized orders from Bronze."
)
def orders_cleaned():

    return (
        spark.readStream.table(SOURCE_TABLE)

        # Convert monthly order arrays into individual rows.
        .select(
            "year",
            "month",
            "_ingested_at",
            "_source_file",
            F.explode("orders").alias("order")
        )

        # Extract and standardize order attributes.
        .select(
            F.trim(F.col("order.order_id")).alias("order_id"),

            F.col("order.customer_id").alias("customer_id"),

            F.try_to_timestamp(
                F.col("order.order_timestamp")
            ).alias("order_timestamp"),

            F.upper(
                F.trim(F.col("order.currency"))
            ).alias("currency"),

            F.lower(
                F.trim(F.col("order.status"))
            ).alias("status"),

            F.col("order.total")
                .try_cast("decimal(18,2)")
                .alias("total"),

            F.col("order.discounted_total")
                .try_cast("decimal(18,2)")
                .alias("discounted_total"),

            F.col("order.total_products").alias("total_products"),

            F.col("order.total_quantity").alias("total_quantity"),

            F.col("order.items").alias("items"),

            "year",
            "month",
            "_ingested_at",
            "_source_file"
        )

        # Standardize nested item attributes.
        .withColumn(
            "items",
            F.transform(
                "items",
                lambda item: F.when(
                    item.isNotNull(),
                    F.struct(
                        item["product_id"].alias("product_id"),

                        item["quantity"].alias("quantity"),

                        item["unit_price"]
                            .try_cast("decimal(18,2)")
                            .alias("unit_price"),

                        item["discount_percentage"]
                            .try_cast("decimal(5,2)")
                            .alias("discount_percentage"),

                        item["total"]
                            .try_cast("decimal(18,2)")
                            .alias("total"),

                        item["discounted_total"]
                            .try_cast("decimal(18,2)")
                            .alias("discounted_total")
                    )
                )
            )
        )
    )


# 2. VALIDATE ORDERS AND CAPTURE QUALITY METRICS

@dp.temporary_view(name="orders_validated")
@dp.expect_all(ORDER_RULES)
def orders_validated():

    return (
        spark.readStream.table("orders_cleaned")

        # Identify all failed data quality rules.
        .withColumn(
            "_quality_errors",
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
                        for rule_name, rule in ORDER_RULES.items()
                    ]
                ),
                lambda error: error.isNotNull()
            )
        )
    )


# 3. QUARANTINE INVALID ORDERS

@dp.table(
    name="orders_quarantine",
    comment="Invalid orders and their items with quality errors."
)
def orders_quarantine():

    return (
        spark.readStream.table("orders_validated")
        .filter(~F.expr(VALID_ORDER_CONDITION))
    )


# 4. SELECT VALID ORDERS

@dp.temporary_view(name="orders_valid")
def orders_valid():

    return (
        spark.readStream.table("orders_validated")
        .filter(F.expr(VALID_ORDER_CONDITION))
        .drop("_quality_errors")
    )


# 5. PUBLISH ORDER HEADERS

@dp.table(
    name="orders",
    comment="Validated order headers. One row per order."
)
def orders():

    return (
        spark.readStream.table("orders_valid")
        .select(
            "order_id",
            "customer_id",
            "order_timestamp",
            "currency",
            "status",
            "total",
            "discounted_total",
            "total_products",
            "total_quantity",
            "_ingested_at",
            "_source_file"
        )
    )


# 6. PUBLISH ORDER ITEMS

@dp.table(
    name="order_items",
    comment="Validated order items. One row per order line."
)
def order_items():

    return (
        spark.readStream.table("orders_valid")

        # Preserve the original position of each order item.
        .select(
            "order_id",
            "_ingested_at",
            "_source_file",
            F.posexplode("items").alias(
                "item_position",
                "item"
            )
        )

        # Extract individual item attributes.
        .select(
            "order_id",
            "item_position",
            F.col("item.product_id").alias("product_id"),
            F.col("item.quantity").alias("quantity"),
            F.col("item.unit_price").alias("unit_price"),
            F.col("item.discount_percentage").alias(
                "discount_percentage"
            ),
            F.col("item.total").alias("total"),
            F.col("item.discounted_total").alias(
                "discounted_total"
            ),
            "_ingested_at",
            "_source_file"
        )
    )