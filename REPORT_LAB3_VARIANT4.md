# Laboratory Work 3 - Variant 4

## Variant

Group list number: `8`

Formula:

```text
((8 - 1) mod 4) + 1 = 4
```

Task 4: investigate the linear relationship between `BendrasLaikas` and `svoris`, where `svoris` is aggregated by route and date and only one `Masinos tipas` value is considered.

## Datasets Used

This solution uses both required datasets:

- `duom.txt` - raw stop-level data.
- `RouteSummary.txt` - route-date summary data.

The raw file `duom.txt` was used to calculate total stop weight:

```text
sum_svoris = SUM(svoris)
GROUP BY marsrutas, sustojimo data
```

Before grouping, only one `Masinos tipas` value was selected. The script chooses the most common value automatically. In this run the selected value was:

```text
Masinos tipas = van
```

`RouteSummary.txt` was joined with the grouped raw result by:

```text
marsrutas + sustojimo data
```

From `RouteSummary.txt`, `BendrasLaikas` was used as the regression label. Because it is stored as `HH:MM`, it was converted to numeric minutes:

```text
BendrasLaikasMinutes = hours * 60 + minutes
```

## Linear Regression Setup

Spark ML `LinearRegression` was applied with:

- feature: `sum_svoris`
- label: `BendrasLaikasMinutes`

The model form is:

```text
BendrasLaikasMinutes = coefficient * sum_svoris + intercept
```

## Pseudocode

```text
READ duom.txt as Spark text DataFrame
SPLIT text lines into individual stop records
EXTRACT marsrutas, sustojimo data, Masinos tipas, svoris

COUNT raw rows
FIND the most common Masinos tipas
FILTER raw rows by selected Masinos tipas
GROUP BY marsrutas, sustojimo data
CALCULATE SUM(svoris) as sum_svoris

READ RouteSummary.txt as Spark DataFrame
CONVERT BendrasLaikas from HH:MM to minutes

JOIN grouped raw data with RouteSummary data by marsrutas and sustojimo data
ASSEMBLE sum_svoris into Spark ML features
TRAIN LinearRegression:
    features = sum_svoris
    label = BendrasLaikasMinutes

PRINT selected Masinos tipas, row counts, coefficient, intercept, RMSE, R2, predictions
```

## Results

Command:

```powershell
spark-submit lab3_solution.py > lab3_output.txt
```

Output:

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

Sample predictions:

| marsrutas | sustojimo_data | sum_svoris | actual_minutes | predicted_minutes |
|---|---|---:|---:|---:|
| 102 | 2018-01-02 | 421.30 | 247.00 | 509.52 |
| 102 | 2018-01-03 | 1242.55 | 327.00 | 552.52 |
| 102 | 2018-01-04 | 773.85 | 355.00 | 527.98 |
| 102 | 2018-01-05 | 574.95 | 384.00 | 517.56 |
| 102 | 2018-01-08 | 1023.90 | 347.00 | 541.07 |
| 102 | 2018-01-09 | 1619.30 | 314.00 | 572.25 |
| 102 | 2018-01-10 | 860.35 | 271.00 | 532.51 |
| 102 | 2018-01-11 | 1058.40 | 224.00 | 542.88 |
| 102 | 2018-01-12 | 991.20 | 165.00 | 539.36 |
| 102 | 2018-01-15 | 1141.60 | 392.00 | 547.23 |

## Interpretation

The coefficient is positive, so larger aggregated route weight is associated with a slightly larger predicted route time.

However, `R2 = 0.039764`, meaning `sum_svoris` explains only about 4.0% of the variation in `BendrasLaikasMinutes`. Therefore the linear relationship is weak. Route time likely depends more on other factors such as distance, number of stops, service time, traffic, and route structure.

## Files

- `lab3_solution.py` - simple PySpark DataFrame and Spark ML solution.
- `lab3_output.txt` - output produced by running the script.
- `REPORT_LAB3_VARIANT4.md` - this report.
