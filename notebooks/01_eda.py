from pyspark.sql import SparkSession
from pyspark.sql import functions as F


#Carregamento dos dados

spark = SparkSession.builder.getOrCreate()

SOURCE_PATH = "data/raw/customers.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(SOURCE_PATH)
)

df.show(truncate=False)
df.printSchema()

# Análise estrutural

print(f"Total de registros: {df.count()}")

print(f"Total de colunas: {len(df.columns)}")

print(f"Colunas: {df.columns}")

df.describe().show()

# Identificação de valores nulos

df_nulls = df.select(
    *[
        F.sum(
            F.when(F.col(c).isNull(), 1)
            .otherwise(0)
        ).alias(c)
        for c in df.columns
    ]
)

df_nulls.show()

# Identificação de valores que representam nulos

INVALID_VALUES = ["", "-", "--", "---", "´"]

df_invalid = df.select(
    *[
        F.sum(
            F.when(
                F.trim(F.col(c)).isin(INVALID_VALUES),
                1
            ).otherwise(0)
        ).alias(c)
        for c in df.columns
    ]
)

df_invalid.show()

# Análise de duplicidades

df_duplicates = (
    df.groupBy("id")
    .count()
    .filter(F.col("count") > 1)
)

df_duplicates.show()

# Para recuperar todos os registros duplicados:

df_duplicate_records = df.join(
    df_duplicates.select("id"),
    on="id",
    how="inner"
)

df_duplicate_records.show(truncate=False)

# Análise de domínio

(
    df.groupBy("st_cliente")
    .count()
    .orderBy(F.desc("count"))
    .show()
)

# Análise de conversão de tipos

df_cast_analysis = (
    df.withColumn(
        "renda_convertida",
        F.expr("try_cast(vl_renda as decimal(18,2))")
    )
    .withColumn(
        "nascimento_convertido",
        F.expr("try_cast(dt_nascimento as date)")
    )
)

df_cast_errors = df_cast_analysis.filter(
    (
        F.col("vl_renda").isNotNull()
        & F.col("renda_convertida").isNull()
    )
    |
    (
        F.col("dt_nascimento").isNotNull()
        & F.col("nascimento_convertido").isNull()
    )
)

df_cast_errors.show(truncate=False)

# Criando um Data Profiling reutilizável

def profile_dataframe(df):

    total = df.count()

    if total == 0:
        return None

    metrics = []

    for column in df.columns:

        value = F.col(column)

        metrics.extend([
            F.sum(
                F.when(value.isNull(), 1)
                .otherwise(0)
            ).alias(f"{column}__nulls"),

            F.countDistinct(value)
            .alias(f"{column}__distinct"),

            F.sum(
                F.when(
                    F.trim(value.cast("string"))
                    .isin(INVALID_VALUES),
                    1
                ).otherwise(0)
            ).alias(f"{column}__invalid")
        ])

    result = df.agg(*metrics).first().asDict()

    rows = []

    for column in df.columns:

        nulls = result[f"{column}__nulls"]

        rows.append((
            column,
            total,
            nulls,
            round(nulls / total * 100, 2),
            result[f"{column}__distinct"],
            result[f"{column}__invalid"]
        ))

    return spark.createDataFrame(
        rows,
        [
            "column_name",
            "total_records",
            "null_count",
            "null_percentage",
            "distinct_count",
            "invalid_count"
        ]
    )

df_profile = profile_dataframe(df)

df_profile.show(truncate=False)