# products_categories_example.py

# Импортируем ключевые классы/функции из PySpark:
# - SparkSession: создание сессии для работы со Spark
# - DataFrame: тип, обозначающий датафрейм
# - типы данных для схем (StructType, StructField, IntegerType, StringType)
# - функции для работы с колонками (col), а также coalesce и lit для подмены null на текст
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import col, coalesce, lit


def product_category_pairs(
    products_df: DataFrame,
    categories_df: DataFrame,
    product_categories_df: DataFrame
) -> DataFrame:
    """
    Функция строит единый датафрейм с колонками:
    - product_name
    - category_name (может быть null, если у продукта нет категории)

    Как это работает:
    1) Берём все продукты (p).
    2) LEFT JOIN со связями (pc) по product_id.
       - LEFT нужен, чтобы продукт без связи всё равно остался в результате.
    3) LEFT JOIN с категориями (c) по category_id из pc.
       - Если связей нет, колонка категории останется null.
    4) Выбираем только имена продуктов и имена категорий.
    """

    return (
        products_df.alias("p")
        # Соединяем продукты со связями по product_id (оставляем все продукты)
        .join(product_categories_df.alias("pc"),
              col("p.product_id") == col("pc.product_id"),
              "left")
        # Соединяем связи с категориями по category_id
        .join(categories_df.alias("c"),
              col("pc.category_id") == col("c.category_id"),
              "left")
        # Оставляем ровно две колонки: имя продукта и имя категории
        .select(
            col("p.product_name").alias("product_name"),
            col("c.category_name").alias("category_name")
        )
    )


def main():
    # 1) Создаём SparkSession — точка входа в Spark-приложение.
    #    appName — просто название для удобства в логах.
    spark = SparkSession.builder.appName("ProductsCategories").getOrCreate()

    # 2) Описываем схемы (структуры) для наших таблиц.
    #    Это нужно, чтобы датафреймы знали типы колонок.
    products_schema = StructType([
        StructField("product_id", IntegerType(), False),   # уникальный id продукта
        StructField("product_name", StringType(), False),  # имя продукта
    ])

    categories_schema = StructType([
        StructField("category_id", IntegerType(), False),   # уникальный id категории
        StructField("category_name", StringType(), False),  # имя категории
    ])

    product_categories_schema = StructType([
        StructField("product_id", IntegerType(), False),    # ссылка на продукт
        StructField("category_id", IntegerType(), False),   # ссылка на категорию
    ])

    # 3) Создаём примерные датафреймы из списков кортежей (как будто это строки таблиц).
    #    В реальной задаче вы чаще будете читать из файлов/БД (spark.read.csv/parquet/jdbc и т.п.).
    products_df = spark.createDataFrame([
        (1, "iPhone 15"),
        (2, "MacBook Air"),
        (3, "Apple Watch"),
        (4, "AirPods Pro"),
        (5, "Vision Pro"),  # у этого продукта нет категории (демонстрация)
    ], schema=products_schema)

    categories_df = spark.createDataFrame([
        (10, "Smartphones"),
        (11, "Laptops"),
        (12, "Wearables"),
        (13, "Audio"),
    ], schema=categories_schema)

    product_categories_df = spark.createDataFrame([
        (1, 10),  # iPhone 15 -> Smartphones
        (2, 11),  # MacBook Air -> Laptops
        (3, 12),  # Apple Watch -> Wearables
        (4, 13),  # AirPods Pro -> Audio
        # (5, ?)  нет строки — значит, категория отсутствует
    ], schema=product_categories_schema)

    # 4) Применяем нашу функцию: получаем пары "продукт — категория"
    #    и продукты без категорий (у них category_name будет null).
    result_df = product_category_pairs(products_df, categories_df, product_categories_df)

    # 5) Показываем полный результат (с null там, где нет категории).
    print("Все пары и продукты без категорий (category_name = null):")
    result_df.orderBy("product_name", "category_name").show(truncate=False)

    # 6) Часто удобно заменить null на понятную подпись, например "No category".
    #    Для этого используем coalesce(col, lit("...")): вернёт первое НЕ-null значение.
    print("Тот же результат с меткой вместо null:")
    result_pretty = result_df.select(
        col("product_name"),
        coalesce(col("category_name"), lit("No category")).alias("category_name")
    )
    result_pretty.orderBy("product_name", "category_name").show(truncate=False)

    # 7) Если нужны только продукты без категорий — фильтруем по isNull.
    print("Только продукты без категорий:")
    result_df.filter(col("category_name").isNull()).show(truncate=False)

    # 8) Корректно завершаем сессию Spark.
    spark.stop()


if __name__ == "__main__":
    # Точка входа при запуске файла как скрипта:
    #   python products_categories_example.py
    main()
