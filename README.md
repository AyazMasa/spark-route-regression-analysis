# Spark Route Time Regression

## Overview

This project is a student-level PySpark regression analysis for route and transport data. It uses Spark DataFrames to parse stop-level route records, aggregate package weight by route and date, join the result with route summary data, and train a Spark ML linear regression model.

The analysis checks whether aggregated stop weight (`svoris`) has a linear relationship with total route time (`BendrasLaikas`).

## Problem statement

The task is to investigate how well total stop weight can explain route duration for one vehicle type. The model uses:

- Feature: aggregated route-date weight, `sum_svoris`
- Label: route duration converted from `HH:MM` to minutes

The goal is not to build a production predictor. The goal is to practice distributed data processing with PySpark and a simple Spark ML regression workflow.

## Dataset note

The original raw dataset file, `duom.txt`, is about 223 MB and is intentionally excluded from this public repository. It also contains detailed operational fields, so it should not be committed without confirming publication rights and anonymization.

The script expects the full local data files to be named:

- `duom.txt`
- `RouteSummary.txt`

Both full data files are treated as local-only inputs and are ignored by Git. For public portfolio use, this repository includes `sample_data/`, a tiny sanitized sample that preserves only the fields needed by the pipeline. The sample data is for smoke-testing the code path and input format only. It does not reproduce the reported metrics.

## Features

- Parses custom `{field=value}` stop records with PySpark SQL functions.
- Extracts route ID, stop date, vehicle type, and package weight.
- Selects the most frequent `Masinos tipas` value automatically.
- Aggregates total weight by route and stop date.
- Joins stop-level aggregates with route summary data.
- Converts route duration from `HH:MM` to numeric minutes.
- Trains a Spark ML `LinearRegression` model.
- Prints regression coefficients, RMSE, R2, and sample predictions.

## Technologies used

- Python
- Apache Spark
- PySpark DataFrames
- Spark SQL functions
- Spark MLlib / Spark ML `LinearRegression`

## Data processing pipeline

1. Read `duom.txt` as a Spark text DataFrame.
2. Split text lines into individual stop records.
3. Extract `marsrutas`, `sustojimo data`, `Masinos tipas`, and `svoris`.
4. Cast `svoris` to numeric type.
5. Count vehicle types and select the most frequent one.
6. Filter records to the selected vehicle type.
7. Group by route and date.
8. Calculate `sum_svoris`.
9. Read `RouteSummary.txt`.
10. Convert `BendrasLaikas` from `HH:MM` to minutes.
11. Join the aggregated raw data with the route summary data.

## Machine learning workflow

1. Use `VectorAssembler` to create Spark ML feature vectors from `sum_svoris`.
2. Use `BendrasLaikasMinutes` as the regression label.
3. Train a Spark ML `LinearRegression` model.
4. Evaluate the fitted model with RMSE and R2.
5. Print a small table of actual and predicted route durations.

## Project structure

```text
.
|-- .gitignore
|-- README.md
|-- requirements.txt
|-- lab3_solution.py
|-- REPORT_LAB3_VARIANT4.md
|-- lab3_output.txt
`-- sample_data/
    |-- README.md
    |-- duom_sample.txt
    `-- RouteSummary_sample.txt
```

Local dataset/course files that should not be committed:

```text
duom.txt
RouteSummary.txt
lab3en.zip
```

## How to run

Install the Python dependency:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Run with the full local dataset:

```powershell
spark-submit lab3_solution.py
```

The script reads `duom.txt` and `RouteSummary.txt` from the project root by default.

Run with the sanitized sample data:

```powershell
$env:RAW_DATA_PATH = "sample_data/duom_sample.txt"
$env:SUMMARY_DATA_PATH = "sample_data/RouteSummary_sample.txt"
spark-submit lab3_solution.py
Remove-Item Env:RAW_DATA_PATH
Remove-Item Env:SUMMARY_DATA_PATH
```

The sample run is only a smoke test. The output metrics will not match the full-data results below.

## Results / metrics

The following metrics were produced from the full local dataset:

```text
Selected Masinos tipas: van
Raw rows before filtering: 402117
Rows after filtering: 364828
Grouped rows: 7033
Joined rows used for regression: 6686
Coefficient: 0.052362
Intercept: 487.457641
RMSE: 108.425635
R2: 0.039764
```

The positive coefficient means that larger aggregated route weight is associated with a slightly larger predicted route time. However, the R2 value is low, so weight alone explains only a small part of the variation in route duration.

## Limitations

- The model uses only one feature: aggregated weight.
- The reported `R2` is about 0.04, so the linear relationship is weak.
- The script fits and evaluates on the same joined dataset.
- The parser is designed for the provided coursework data format.
- The full raw dataset is not included because it is large and may contain sensitive operational fields.
- Route duration probably depends on many missing factors, such as distance, number of stops, service time, traffic, and route structure.

## What I learned

- How to process semi-structured text records with Spark DataFrames.
- How to aggregate raw transport records into route-level features.
- How to join multiple Spark DataFrames for model preparation.
- How to use `VectorAssembler` and Spark ML linear regression.
- How to interpret weak regression results honestly.
- How to prepare a big-data coursework project for a public GitHub portfolio without publishing large raw data.

## Future improvements

- Add a train/test split for a more realistic evaluation.
- Include more explanatory features such as distance, stop count, package count, and route type.
- Add command-line arguments for data paths.
- Add a small automated smoke test around the sample data.
- Create a fully anonymized reproducible dataset if publication rights allow it.
