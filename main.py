# This is a sample Python script.

# Press Ctrl+F5 to execute it or replace it with your code.
# Press Double Shift to search everywhere for classes, files, tool windows, actions, and settings.


def print_hi(name):
    # Use a breakpoint in the code line below to debug your script.
    print(f'Hi, {name}')  # Press F9 to toggle the breakpoint.


# Press the green button in the gutter to run the script.
if __name__ == '__main__':
    print_hi('PyCharm')

# See PyCharm help at https://www.jetbrains.com/help/pycharm/

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, round

spark = SparkSession.builder.appName("DataAnalysis").getOrCreate()

# 1. Завантаження CSV
users_df = spark.read.csv("users.csv", header=True, inferSchema=True)
purchases_df = spark.read.csv("purchases.csv", header=True, inferSchema=True)
products_df = spark.read.csv("products.csv", header=True, inferSchema=True)

print("=== USERS DATA ===")
users_df.show()

print("=== PURCHASES DATA ===")
purchases_df.show()

print("=== PRODUCTS DATA ===")
products_df.show()


# 2. Очистка даних
users_df = users_df.dropna()
purchases_df = purchases_df.dropna()
products_df = products_df.dropna()

print("=== CLEANED USERS ===")
users_df.show()


# 3. Об'єднання таблиць
df = purchases_df \
    .join(users_df, on="user_id", how="inner") \
    .join(products_df, on="product_id", how="inner")

# Додаємо загальну суму покупки
df = df.withColumn("total_price", col("quantity") * col("price"))

print("=== JOINED DATA ===")
df.show()


# 4. Загальні витрати по категоріях
total_by_category = df.groupBy("category") \
    .agg(_sum("total_price").alias("total_spent"))

print("=== TOTAL BY CATEGORY ===")
total_by_category.show()


# 5. Фільтр: вік 18-25
young_df = df.filter((col("age") >= 18) & (col("age") <= 25))

young_spending = young_df.groupBy("category") \
    .agg(_sum("total_price").alias("young_total"))

print("=== AGE 18-25 SPENDING ===")
young_spending.show()


# 6. Обчислення частки
total_young_sum = young_spending.agg(_sum("young_total")).collect()[0][0]

share_df = young_spending.withColumn(
    "percentage",
    round((col("young_total") / total_young_sum) * 100, 2)
)

print("=== PERCENTAGE SHARE ===")
share_df.show()


# 7. ТОП-3 категорії
top3 = share_df.orderBy(col("percentage").desc()).limit(3)

print("=== TOP 3 CATEGORIES ===")
top3.show()


spark.stop()
