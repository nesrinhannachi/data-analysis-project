# spark-code/etl.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

def create_spark_session():
    """إنشاء جلسة Spark"""
    return SparkSession.builder \
        .appName("Bikes_ETL_Pipeline") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

def read_csv_files(spark, base_path):
    """قراءة ملفات CSV"""
    print("📂 Reading CSV files...")
    
    bikes_df = spark.read.csv(f"{base_path}/bikes.csv", header=True, inferSchema=True)
    shops_df = spark.read.csv(f"{base_path}/bikeshops.csv", header=True, inferSchema=True)
    orders_df = spark.read.csv(f"{base_path}/orders.csv", header=True, inferSchema=True)
    
    print(f"✅ Bikes: {bikes_df.count()} rows")
    print(f"✅ Shops: {shops_df.count()} rows")
    print(f"✅ Orders: {orders_df.count()} rows")
    
    return bikes_df, shops_df, orders_df

def data_quality_checks(bikes_df, shops_df, orders_df):
    """مراقبة جودة البيانات"""
    print("\n🔍 Data Quality Checks...")
    
    # 1. التحقق من القيم الفارغة
    print("\n1. Missing values:")
    for df, name in [(bikes_df, "Bikes"), (shops_df, "Shops"), (orders_df, "Orders")]:
        null_counts = [(col, df.filter(col(col).isNull()).count()) for col in df.columns]
        null_counts = [(col, count) for col, count in null_counts if count > 0]
        if null_counts:
            print(f"   {name}: {null_counts}")
    
    # 2. التحقق من التكرارات
    print("\n2. Duplicates:")
    print(f"   Bikes duplicates: {bikes_df.count() - bikes_df.dropDuplicates(['bike_id']).count()}")
    print(f"   Shops duplicates: {shops_df.count() - shops_df.dropDuplicates(['shop_id']).count()}")
    print(f"   Orders duplicates: {orders_df.count() - orders_df.dropDuplicates(['order_id']).count()}")
    
    # 3. التحقق من المدى
    print("\n3. Value ranges:")
    if 'price' in bikes_df.columns:
        min_price = bikes_df.agg(min('price')).collect()[0][0]
        max_price = bikes_df.agg(max('price')).collect()[0][0]
        print(f"   Bike prices: {min_price} - {max_price} €")

def clean_data(bikes_df, shops_df, orders_df):
    """تنظيف البيانات"""
    print("\n🧹 Cleaning data...")
    
    # تنظيف Bikes
    bikes_clean = (bikes_df
        .dropDuplicates(['bike_id'])
        .fillna({
            'category': 'Unknown',
            'brand': 'Unknown',
            'price': 0
        })
        .withColumn('price', round(col('price'), 2))
    )
    
    # تنظيف Shops
    shops_clean = (shops_df
        .dropDuplicates(['shop_id'])
        .fillna({
            'shop_type': 'Physical',
            'region': 'Unknown'
        })
    )
    
    # تنظيف Orders
    orders_clean = (orders_df
        .dropDuplicates(['order_id'])
        .fillna({
            'quantity': 1,
            'discount': 0,
            'total_amount': 0
        })
        .withColumn('date', to_date(col('date'), 'yyyy-MM-dd'))
        .filter(col('order_id').isNotNull())
    )
    
    return bikes_clean, shops_clean, orders_clean

def save_as_parquet(bikes_df, shops_df, orders_df, output_path):
    """حفظ البيانات كـ Parquet"""
    print(f"\n💾 Saving as Parquet to {output_path}...")
    
    # حفظ جداول البعد
    bikes_df.write.mode('overwrite').parquet(f"{output_path}/dim_bikes")
    shops_df.write.mode('overwrite').parquet(f"{output_path}/dim_shops")
    orders_df.write.mode('overwrite').parquet(f"{output_path}/fact_orders")
    
    print("✅ Data saved successfully!")

def main():
    """الدالة الرئيسية"""
    print("="*60)
    print("🚀 STARTING BIKES SALES ETL PIPELINE")
    print("="*60)
    
    # 1. إنشاء جلسة Spark
    spark = create_spark_session()
    
    # 2. مسارات الملفات
    input_path = "/home/jovyan/data/raw"  # في حاوية Jupyter
    output_path = "/home/jovyan/data/processed"
    
    try:
        # 3. قراءة البيانات
        bikes_df, shops_df, orders_df = read_csv_files(spark, input_path)
        
        # 4. مراقبة الجودة
        data_quality_checks(bikes_df, shops_df, orders_df)
        
        # 5. التنظيف
        bikes_clean, shops_clean, orders_clean = clean_data(bikes_df, shops_df, orders_df)
        
        # 6. الحفظ
        save_as_parquet(bikes_clean, shops_clean, orders_clean, output_path)
        
        # 7. تقرير
        print("\n" + "="*60)
        print("📊 ETL COMPLETION REPORT")
        print("="*60)
        print(f"📅 Timestamp: {datetime.now()}")
        print(f"📁 Input: {input_path}")
        print(f"📁 Output: {output_path}")
        print(f"✅ Bikes: {bikes_clean.count()} rows")
        print(f"✅ Shops: {shops_clean.count()} rows")
        print(f"✅ Orders: {orders_clean.count()} rows")
        print("\n🎉 ETL Pipeline completed successfully!")
        
    except Exception as e:
        print(f"❌ Error in ETL pipeline: {e}")
        raise
    
    finally:
        spark.stop()
        print("\n🔚 Spark session closed.")

if __name__ == "__main__":
    main()