import os
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, functions as F


base_dir = Path(__file__).resolve().parent
raw_path = os.environ.get("RAW_DATA_PATH", str(base_dir / "duom.txt"))
summary_path = os.environ.get("SUMMARY_DATA_PATH", str(base_dir / "RouteSummary.txt"))

spark = SparkSession.builder.appName("Lab3Variant4").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# duom.txt stores many {field=value} stop records in each text line.
records = (
    spark.read.text(raw_path)
    .select(
        F.explode(
            F.split(F.regexp_replace("value", r"\}\}\s*\{\{", "}}~~{{"), "~~")
        ).alias("record")
    )
    .filter(F.length("record") > 0)
)

stops_text = records.select(
    F.regexp_extract("record", r"\{marsrutas=([^}]*)\}", 1).alias("marsrutas"),
    F.regexp_extract("record", r"\{sustojimo data=([^}]*)\}", 1).alias("sustojimo_data"),
    F.regexp_extract("record", r"\{Masinos tipas=([^}]*)\}", 1).alias("masinos_tipas"),
    F.regexp_extract("record", r"\{svoris=([^}]*)\}", 1).alias("svoris_text"),
).filter(F.col("marsrutas") != "")
stops = stops_text.withColumn("svoris", F.expr("try_cast(svoris_text as double)")).drop("svoris_text")

raw_rows = stops.count()
tipas_counts = (
    stops.filter(F.col("masinos_tipas") != "")
    .groupBy("masinos_tipas")
    .count()
    .orderBy(F.desc("count"), F.col("masinos_tipas"))
)
selected_tipas = tipas_counts.first()["masinos_tipas"]

filtered = stops.filter(F.col("masinos_tipas") == selected_tipas)
filtered_rows = filtered.count()

grouped = filtered.groupBy("marsrutas", "sustojimo_data").agg(F.sum("svoris").alias("sum_svoris"))
grouped_rows = grouped.count()

summary = spark.read.option("header", True).csv(summary_path)
time_parts = F.split("BendrasLaikas", ":")
summary_prepared = summary.select(
    F.col("marsrutas"),
    F.col("sustojimo data").alias("sustojimo_data"),
    (time_parts.getItem(0).cast("double") * 60 + time_parts.getItem(1).cast("double")).alias("BendrasLaikasMinutes"),
)

joined = grouped.join(summary_prepared, ["marsrutas", "sustojimo_data"], "inner").filter(
    F.col("sum_svoris").isNotNull() & F.col("BendrasLaikasMinutes").isNotNull()
)
joined_rows = joined.count()

model_data = VectorAssembler(inputCols=["sum_svoris"], outputCol="features").transform(joined)
model_data = model_data.select(
    "features", F.col("BendrasLaikasMinutes").alias("label"),
    "marsrutas", "sustojimo_data", "sum_svoris", "BendrasLaikasMinutes"
)

model = LinearRegression(featuresCol="features", labelCol="label").fit(model_data)
predictions = model.transform(model_data)

print(f"Selected Masinos tipas: {selected_tipas}")
print(f"Raw rows before filtering: {raw_rows}")
print(f"Rows after filtering: {filtered_rows}")
print(f"Grouped rows: {grouped_rows}")
print(f"Joined rows used for regression: {joined_rows}")
print(f"Coefficient: {model.coefficients[0]:.6f}")
print(f"Intercept: {model.intercept:.6f}")
print(f"RMSE: {model.summary.rootMeanSquaredError:.6f}")
print(f"R2: {model.summary.r2:.6f}")
print("Sample predictions:")
predictions.select(
    "marsrutas",
    "sustojimo_data",
    F.round("sum_svoris", 2).alias("sum_svoris"),
    F.round("BendrasLaikasMinutes", 2).alias("actual_minutes"),
    F.round("prediction", 2).alias("predicted_minutes"),
).orderBy("marsrutas", "sustojimo_data").show(10, truncate=False)

spark.stop()
