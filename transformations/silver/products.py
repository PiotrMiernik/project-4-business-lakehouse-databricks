from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name='products_cleaned',
    comment='Flttened and cleaned product records from Bronze.'
)
def products_cleaned():

    # Read Bronze streaming table
    df = spark.readStream.table(
        'business_lakehouse.bronze.products_streaming'
    )

    # Explode products array
    df_exploaded = df.select(
        F.explode('products').alias('product'),
        F.col('_ingested_at'),
        F.col('_source_file')
    )

    # Flatten nested fields
    df_flat = df_exploaded.select(
        F.col('product.id').alias('product_id'),
        F.col('product.sku').alias('sku'),
        F.col("product.title").alias("title"),
        F.col("product.description").alias("description"),
        F.col("product.category").alias("category"),
        F.col("product.brand").alias("brand"),
        F.col("product.price").alias("price"),
        F.col("product.discountPercentage").alias("discount_percentage"),
        F.col("product.rating").alias("rating"),
        F.col("product.stock").alias("stock"),
        F.col("product.availabilityStatus").alias("availability_status"),
        F.col("product.minimumOrderQuantity").alias("minimum_order_quantity"),
        F.col("product.dimensions.width").alias("width"),
        F.col("product.dimensions.height").alias("height"),
        F.col("product.dimensions.depth").alias("depth"),
        F.col("product.meta.barcode").alias("barcode"),
        F.col("product.meta.createdAt").alias("created_at"),
        F.col("product.meta.updatedAt").alias("updated_at"),
        F.col("product.tags").alias("tags"),
        F.col("product.images").alias("images"),
        F.col("product.reviews").alias("reviews"),
        F.col("_ingested_at"),
        F.col("_source_file")
    )

    # Type casting
    df_clean = (
        df_flat
        .withColumn(
            'price',
            F.col('price').cast('decimal(12,2)')
        )
        .withColumn(
            'created_at',
            F.to_timestamp('created_at')
        )
        .withColumn(
            'updated_at',
            F.to_timestamp('updated_at')
        )
    )

    # Standardization
    df_clean = (
        df_clean
        .withColumn('title', F.trim('title'))
        .withColumn('brand', F.trim('brand'))
        .withColumn('category', F.lower(F.trim('category')))
        .withColumn('sku', F.upper(F.trim('sku')))
    )

    return df_clean

# Critical data quality rules
PRODUCT_CRITICAL_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "valid_price": "price IS NOT NULL AND price >= 0",
    "valid_stock": "stock IS NOT NULL AND stock >= 0",
    "valid_sku": "sku IS NOT NULL AND trim(sku) <> ''"
}

# Monitoring rules
PRODUCT_MONITORING_RULES = {
    "valid_rating": "rating IS NULL OR rating BETWEEN 0 AND 5",
    "valid_dates": (
        "created_at IS NOT NULL "
        "AND updated_at IS NOT NULL "
        "AND updated_at >= created_at"
    ),
    "brand_completeness": "brand IS NOT NULL"
}

@dp.temporary_view(
    name='products_validated'
)

def products_validated():
     
    df = spark.readStream.table('business_lakehouse.silver.products_cleaned')

    critical_condition = " AND ".join(
        f"({rule})" for rule in PRODUCT_CRITICAL_RULES.values()
    )

    return df.withColumn(
        'is_valid',
        F.coalesce(
            F.expr(critical_condition),
            F.lit(False)
        )
    )

@dp.table(
    name='products_changes',
    comment='Valid product records prepared for AUTO CDC.'
)

@dp.expect_all(PRODUCT_MONITORING_RULES)

def products_changes():
    return(
        spark
        .readStream
        .table('products_validated')
        .filter(F.col('is_valid'))
        .drop("is_valid")
    )

@dp.table(
    name='products_quarantine',
    comment='Product records rejected by critical data quality rules.'
)

def products_quarantine():
    
    df = spark.readStream.table('products_validated')
    
    return(
        df
        .filter(~F.col('is_valid'))
        .withColumn(
            'quarantine_timestamp',
            F.current_timestamp()
        )
    )

# AUTO CDC - SCD Type 1
dp.create_streaming_table(
    name='products',
    comment='Current state of products maintained using AUTO CDC SCD Type 1.'
)

dp.create_auto_cdc_flow(
    target='products',
    source='products_changes',
    keys=['product_id'],
    sequence_by=F.struct(
        F.col('updated_at'),
        F.col('_ingested_at')
    ),
    stored_as_scd_type=1,
    except_column_list=['_source_file']
)












