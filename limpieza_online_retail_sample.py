from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, size, when, concat, upper, lower, substring, to_date, split, sum as _sum, avg, count, desc, regexp_replace
# 1. Crear sesión de Spark
spark = SparkSession.builder \
    .appName("ETL_Ventas_Limpieza_Online_Retail_Sample") \
    .master("local[*]") \
    .getOrCreate()
df_clean = spark.read.csv("online_retail_sample.csv", header=True, inferSchema=True)

df_clean = df_clean.withColumn("Quantity", trim(col("Quantity")))
df_clean = df_clean.dropDuplicates()

df_clean = df_clean.withColumn(
    "Description",
    when(
        col("Description").isNotNull(),
        concat(
            upper(substring(trim(col("Description")), 1, 1)),
            lower(substring(trim(col("Description")), 2, 100))
        )
    ).otherwise(None)
)



df_clean = df_clean.withColumn(
    "UnitPrice",
    when(col("UnitPrice").rlike("^[0-9]+(\\.[0-9]+)?$"), col("UnitPrice").cast("double")).otherwise(None)
)


moda_unitprice = df_clean.filter(col("UnitPrice").isNotNull()) \
    .groupBy("UnitPrice") \
    .agg(count("UnitPrice").alias("frequency")) \
    .orderBy(desc("frequency")) \
    .first()["UnitPrice"]


moda_CustomerID = df_clean.filter(col("CustomerID").isNotNull()) \
    .groupBy("CustomerID") \
    .agg(count("CustomerID").alias("frequency")) \
    .orderBy(desc("frequency")) \
    .first()["CustomerID"]



df_clean = df_clean.na.fill({"UnitPrice": moda_unitprice})
df_clean = df_clean.na.fill({"CustomerID": moda_CustomerID})

#df_clean = df_clean.withColumn(
#    "CustomerID",
#    when(col("CustomerID").isNull(), moda_CustomerID).otherwise(col("CustomerID"))
#)
#
#df_clean = df_clean.withColumn(
#    "UnitPrice",
#    when(col("UnitPrice").isNull(), moda_unitprice).otherwise(col("UnitPrice")) /
#    "UnitPrice",
#)


df_clean = df_clean.withColumn(
    "Country",
    regexp_replace(col("Country"), '"', "")
)

# Limpiar y separar fecha y tiempo
df_clean = df_clean.withColumn("InvoiceDate_clean", trim(col("InvoiceDate")))
df_clean = df_clean.withColumn("date_time_split", split(col("InvoiceDate_clean"), " "))
df_clean = df_clean.withColumn("date_part", trim(col("date_time_split")[0]))
df_clean = df_clean.withColumn("InvoiceDate", 
    when(col("date_part").rlike("^\\d{2}/\\d{2}/\\d{4}$"), 
         to_date(col("date_part"), "MM/dd/yyyy"))
    .when(col("date_part").rlike("^\\d{4}/\\d{2}/\\d{2}$"), 
          to_date(col("date_part"), "yyyy/MM/dd"))
    .when(col("date_part").rlike("^\\d{4}-\\d{2}-\\d{2}$"), 
          to_date(col("date_part"), "yyyy-MM-dd"))
    .when(col("date_part").rlike("^\\d{2}-\\d{2}-\\d{4}$"), 
          to_date(col("date_part"), "dd-MM-yyyy"))
    .otherwise(to_date(col("date_part")))
)
df_clean = df_clean.withColumn("InvoiceTime", 
    when(size(col("date_time_split")) > 1, trim(col("date_time_split")[1]))
    .otherwise(None)
)
df_clean = df_clean.drop("InvoiceDate_clean", "date_time_split", "date_part")



online_retail_sample_clean = df_clean.coalesce(1).write.mode("overwrite").option("header", True).csv("out/online_retail_sample_clean")