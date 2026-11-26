"""Домашнє завдання 3. Аналіз даних у PySpark."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = "files"


def header(title: str) -> None:
    print(f"\n{'=' * 70}\n{title}\n{'=' * 70}")


spark = (
    SparkSession.builder.appName("goit-de-hw-03")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# ---------------------------------------------------------------------------
# 1. Завантаження CSV-файлів у окремі DataFrame
# ---------------------------------------------------------------------------
read_csv = lambda name: spark.read.csv(  # noqa: E731
    f"{DATA_DIR}/{name}.csv", header=True, inferSchema=True
)

users_df = read_csv("users")
purchases_df = read_csv("purchases")
products_df = read_csv("products")

header("P1. Завантажені дані")
for name, df in [("users", users_df), ("purchases", purchases_df), ("products", products_df)]:
    print(f"\n{name}: {df.count()} рядків")
    df.printSchema()
    df.show(5)

# ---------------------------------------------------------------------------
# 2. Очищення даних: видалення рядків з пропущеними значеннями
# ---------------------------------------------------------------------------
header("P2. Очищення даних (dropna)")
cleaned = {}
for name, df in [("users", users_df), ("purchases", purchases_df), ("products", products_df)]:
    clean_df = df.dropna()
    cleaned[name] = clean_df
    print(f"{name}: {df.count()} -> {clean_df.count()} рядків")

users_df = cleaned["users"]
purchases_df = cleaned["purchases"]
products_df = cleaned["products"]

# Перевірка: пропущених значень не залишилось
for name, df in cleaned.items():
    print(f"\nПропущені значення в {name} після очищення:")
    df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
    ).show()

# Покупки з інформацією про продукт; сума покупки = quantity * price
purchases_products_df = purchases_df.join(
    products_df, on="product_id", how="inner"
).withColumn("total_amount", F.col("quantity") * F.col("price"))

# Додатково з інформацією про користувача (потрібен вік для етапів 4-6)
purchases_full_df = purchases_products_df.join(users_df, on="user_id", how="inner")

# ---------------------------------------------------------------------------
# 3. Загальна сума покупок за кожною категорією продуктів
# ---------------------------------------------------------------------------
header("P3. Загальна сума покупок за категоріями")
total_by_category_df = (
    purchases_products_df.groupBy("category")
    .agg(F.round(F.sum("total_amount"), 2).alias("total_amount"))
    .orderBy(F.desc("total_amount"))
)
total_by_category_df.show()

# ---------------------------------------------------------------------------
# 4. Сума покупок за категоріями для віку 18–25 включно
# ---------------------------------------------------------------------------
header("P4. Сума покупок за категоріями (вік 18-25)")
young_purchases_df = purchases_full_df.filter(F.col("age").between(18, 25))

young_by_category_df = (
    young_purchases_df.groupBy("category")
    .agg(F.round(F.sum("total_amount"), 2).alias("total_amount"))
    .orderBy(F.desc("total_amount"))
)
young_by_category_df.show()

# ---------------------------------------------------------------------------
# 5. Частка покупок за категоріями від сумарних витрат (вік 18–25)
# ---------------------------------------------------------------------------
header("P5. Частка витрат за категоріями від загальних витрат (вік 18-25), %")
young_total = young_purchases_df.agg(F.sum("total_amount")).first()[0] or 0.0
if young_total == 0:
    raise SystemExit("Немає покупок користувачів віком 18-25 — частку обчислити неможливо")
print(f"Сумарні витрати віком 18-25: {young_total:.2f}\n")

young_share_df = (
    young_purchases_df.groupBy("category")
    .agg(F.sum("total_amount").alias("total_amount"))
    .withColumn(
        "percentage", F.round(F.col("total_amount") / F.lit(young_total) * 100, 2)
    )
    .withColumn("total_amount", F.round("total_amount", 2))
    .orderBy(F.desc("percentage"), F.asc("category"))
)
young_share_df.show()

# ---------------------------------------------------------------------------
# 6. Топ-3 категорії з найвищим відсотком витрат (вік 18–25)
# ---------------------------------------------------------------------------
header("P6. Топ-3 категорії за відсотком витрат (вік 18-25)")
top3_df = young_share_df.orderBy(F.desc("percentage"), F.asc("category")).limit(3)
top3_df.show()

spark.stop()
