"""Assignment 2: Sales Data Processing and Business Intelligence using Spark DataFrames."""
import argparse
import os
import sys
from pathlib import Path
from time import perf_counter
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ['transaction_id', 'product_name', 'category', 'store_location',
           'quantity_sold', 'unit_price', 'transaction_date']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data', default=str(ROOT / 'data' / 'sales.csv'))
    parser.add_argument('--ui', action='store_true', help='Keep Spark UI open until Enter')
    parser.add_argument('--master', default='local[2]')
    args = parser.parse_args()
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    spark = (SparkSession.builder.appName('Assignment2-Sales-DataFrames')
             .master(args.master).config('spark.sql.shuffle.partitions', '4')
             .config('spark.ui.enabled', 'true').getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel('WARN')
    try:
        # 1–2: load CSV as strings first so malformed values can be audited.
        raw = spark.read.option('header', True).option('mode', 'FAILFAST').csv(args.data)
        if raw.columns != COLUMNS:
            raise ValueError(f'Expected columns {COLUMNS}; got {raw.columns}')
        print('\n1. Raw schema and records')
        raw.printSchema()
        raw.show(50, truncate=False)
        for col in COLUMNS:
            raw = raw.withColumn(col, F.trim(F.col(col)))
        print('\n2. Missing values by column')
        raw.select(*[F.sum(F.when(F.col(c).isNull() | (F.col(c) == ''), 1)
                            .otherwise(0)).alias(c) for c in COLUMNS]).show()
        # try_cast returns NULL instead of failing on malformed values under ANSI mode.
        typed = (raw.withColumn('quantity_sold', F.expr('try_cast(quantity_sold as int)'))
                 .withColumn('unit_price', F.expr('try_cast(unit_price as decimal(12,2))'))
                 .withColumn('transaction_date', F.expr('try_cast(transaction_date as date)')))
        reasons = [F.when(F.col(c).isNull() | (F.col(c) == ''), F.lit('missing ' + c))
                   for c in COLUMNS[:4]]
        reasons += [F.when(F.col('quantity_sold').isNull() | (F.col('quantity_sold') <= 0),
                           F.lit('invalid quantity')),
                    F.when(F.col('unit_price').isNull() | (F.col('unit_price') <= 0),
                           F.lit('invalid price')),
                    F.when(F.col('transaction_date').isNull(), F.lit('invalid date'))]
        audited = typed.withColumn('invalid_reason', F.concat_ws('; ', *reasons))
        invalid = audited.filter(F.col('invalid_reason') != '')
        clean = audited.filter(F.col('invalid_reason') == '').drop('invalid_reason')
        print('\n3. Invalid records (excluded, not imputed)')
        invalid.show(50, truncate=False)
        print(f'Raw={raw.count()}, invalid={invalid.count()}, valid={clean.count()}')
        print('\n4. Clean schema')
        clean.printSchema()
        sales = clean.withColumn('total_sales',
            (F.col('quantity_sold') * F.col('unit_price')).cast('decimal(22,2)'))
        print('\n5. Total sales per transaction (INR)')
        sales.orderBy('transaction_id').show(50, truncate=False)
        print('\n6. Category-wise revenue (INR)')
        category = sales.groupBy('category').agg(F.sum('total_sales').alias('revenue'))
        category.orderBy(F.desc('revenue'), 'category').show(truncate=False)
        print('\n7. Top five products by total units sold (revenue also shown)')
        (sales.groupBy('product_name').agg(F.sum('quantity_sold').alias('units_sold'),
             F.sum('total_sales').alias('revenue'))
             .orderBy(F.desc('units_sold'), 'product_name').limit(5).show(truncate=False))
        print('\n8. Location-wise revenue (INR)')
        (sales.groupBy('store_location').agg(F.sum('total_sales').alias('revenue'))
             .orderBy(F.desc('revenue'), 'store_location').show(truncate=False))
        print('\n9. Transactions strictly above INR 10,000')
        sales.filter(F.col('total_sales') > 10000).orderBy(F.desc('total_sales'), 'transaction_id').show(50, truncate=False)
        print('\n10. Overall revenue and quantity')
        sales.agg(F.sum('total_sales').alias('revenue'), F.sum('quantity_sold').alias('units')).show()
        # Lazy query demonstration: constructing transformations should not start a job.
        group = 'lazy-demo'
        sc.setJobGroup(group, 'Lazy evaluation demonstration')
        try:
            before = set(sc.statusTracker().getJobIdsForGroup(group))
            query = (sales.filter(F.col('total_sales') > 10000).groupBy('category')
                     .agg(F.sum('total_sales').alias('revenue')).orderBy(F.desc('revenue'), 'category'))
            after_build = set(sc.statusTracker().getJobIdsForGroup(group))
            print('\n11. Lazy evaluation: job IDs before/after constructing query:', before, after_build)
            print('\nExecution plan (parsed, analyzed, optimized, physical):')
            query.explain(extended=True)
            print('Now invoking collect() action:')
            for row in query.collect():
                print(row)
            print('Job IDs after action:', sc.statusTracker().getJobIdsForGroup(group))
        finally:
            sc.setLocalProperty('spark.jobGroup.id', None)
            sc.setLocalProperty('spark.job.description', None)
        # Same aggregation on the same clean input, with no caching on either path.
        print('\n12. DataFrame vs RDD: category revenue')
        t = perf_counter()
        df_result = {r.category: r.revenue for r in category.collect()}
        df_seconds = perf_counter() - t
        t = perf_counter()
        pair_rdd = sales.select('category', 'total_sales').rdd.map(lambda r: (r.category, r.total_sales))
        reduced = pair_rdd.reduceByKey(lambda a, b: a + b)
        rdd_result = dict(reduced.collect())
        rdd_seconds = perf_counter() - t
        assert df_result == rdd_result, 'RDD and DataFrame results differ'
        print('Matching revenue:', sorted(df_result.items()))
        print(f'DataFrame action: {df_seconds:.4f}s; RDD conversion + action: {rdd_seconds:.4f}s')
        print('Illustrative single-run timings only; warm-up/order and tiny dataset affect them.')
        print('RDD lineage:')
        print(reduced.toDebugString().decode('utf-8'))
        print('Spark UI:', sc.uiWebUrl)
        if args.ui:
            input('Capture Jobs/Stages and SQL execution plan screenshots, then press Enter to stop Spark... ')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
