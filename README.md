[README.md](https://github.com/user-attachments/files/29632290/README.md)
# Smart Agriculture Analytics and Crop Prediction System

A GitHub-ready PySpark project for joining crop, weather, and soil datasets; performing distributed analytics with RDDs, DataFrames, and Spark SQL; building an ETL warehouse; and predicting crop yield with a Random Forest regression pipeline.

## Project structure

```text
smart-agriculture-pyspark/
├── data/
│   ├── README.md
│   └── raw/                         # downloaded CSV files (Git-ignored)
├── docs/
│   ├── images/                      # output screenshots
│   ├── COMMIT_HISTORY.md
│   ├── DATA_DICTIONARY.md
│   └── PROJECT_REPORT.md
├── models/                          # generated Spark ML model
├── notebooks/
│   └── Smart_Agriculture_PySpark_Case_Study.ipynb
├── outputs/                         # generated tables, plots, Parquet, metrics
├── scripts/
│   └── download_data.py
├── src/
│   └── smart_agriculture.py
├── .gitignore
├── Makefile
├── README.md
└── requirements.txt
```

## Main features

- Distributed RDD aggregation and persistence
- DataFrame joins across crop, weather, and soil data
- Spark SQL analytical queries
- EDA histogram and correlation matrix
- Deduplication, null handling, and Parquet warehouse output
- Categorical encoding and Random Forest regression
- Reproducible CLI, notebook, documentation, screenshots, and Git history

## Prerequisites

- Python 3.10–3.12 recommended
- Java 11 or Java 17 recommended
- Git
- At least 4 GB RAM for a comfortable local Spark run

Check Java:

```bash
java -version
```

## Installation

```bash
git clone <your-github-repository-url>
cd smart-agriculture-pyspark

python -m venv .venv
```

Activate the environment:

```bash
# Windows PowerShell
.venv\Scripts\Activate.ps1

# macOS/Linux
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## Dataset setup

The raw CSV files are excluded from Git to keep the repository lightweight. Download the exact expected filenames with:

```bash
python scripts/download_data.py
```

This creates:

```text
data/raw/crop_yield.csv
data/raw/state_soil_data.csv
data/raw/state_weather_data_1997_2020.csv
```

Dataset links and schemas are documented in [`data/README.md`](data/README.md).

## Execution procedure

### Run the complete pipeline

```bash
python src/smart_agriculture.py --data-dir data/raw --output-dir outputs
```

Optional faster run without EDA or ML:

```bash
python src/smart_agriculture.py --skip-eda --skip-ml
```

### Run the notebook

```bash
jupyter lab notebooks/Smart_Agriculture_PySpark_Case_Study.ipynb
```

Run cells from top to bottom. The notebook resolves paths whether Jupyter starts from the repository root or the `notebooks` folder.

## Generated outputs

A complete CLI run creates:

- `outputs/rdd_summary.json`
- `outputs/sql/` CSV result folders
- `outputs/yield_distribution.png`
- `outputs/correlation_matrix.csv`
- `outputs/agri_warehouse/` Parquet dataset
- `outputs/model_metrics.json`
- `outputs/predictions/` Parquet predictions
- `models/random_forest_pipeline/`

## Output screenshots

### Dataset schemas and preview

![Dataset preview](docs/images/01_dataset_preview.png)

### Yield distribution

![Yield distribution](docs/images/02_yield_distribution.png)

### Spark SQL results

![Spark SQL results](docs/images/03_sql_results.png)

### Random Forest metrics

![Model metrics](docs/images/04_model_metrics.png)

Saved notebook metrics:

| Metric | Value |
|---|---:|
| R² | 0.9732952468 |
| RMSE | 135.6057254421 |
| MAE | 15.3017466571 |

> **Modeling note:** the notebook includes `production` as a feature for predicting `yield`. Because yield is often derived from production and area, this may cause target leakage. See [`docs/PROJECT_REPORT.md`](docs/PROJECT_REPORT.md).

## Publish to GitHub

Create an empty repository on GitHub, then run from this project folder:

```bash
git remote add origin https://github.com/<username>/smart-agriculture-pyspark.git
git push -u origin main
```

Do not initialize the remote repository with another README, `.gitignore`, or license because this local repository already contains commits.

## Documentation

- [Project report](docs/PROJECT_REPORT.md)
- [Data dictionary](docs/DATA_DICTIONARY.md)
- [Dataset access](data/README.md)
- [Commit history design](docs/COMMIT_HISTORY.md)

## Reproducibility note

The screenshots and displayed metrics come from the saved outputs in the supplied notebook. This build environment did not contain PySpark or the raw CSV files, so the full Spark pipeline was not re-executed while packaging the repository.
