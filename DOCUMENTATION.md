# Smart Agriculture Analytics and Crop Yield Prediction

## Technical Project Documentation

**Platform:** Apache Spark / PySpark  
**Project type:** Distributed data analytics, ETL, and machine learning case study  
**Primary interface:** Python command-line pipeline and Jupyter notebook

---

## 1. Executive summary

This project develops a distributed analytics workflow for agricultural data using PySpark. It combines crop-yield records with annual weather observations and state-level soil characteristics. The resulting dataset supports production analysis, yield analysis, exploratory data analysis, warehouse creation, and crop-yield prediction.

The original notebook has been reorganized into a GitHub-ready repository with modular Python source code, a reproducible data-download script, dataset documentation, output screenshots, and a structured Git history.

The project demonstrates the following Spark capabilities:

1. Spark session creation and CSV ingestion.
2. Resilient Distributed Dataset (RDD) transformations and aggregations.
3. DataFrame joins, grouping, caching, and persistence.
4. Spark SQL analytical queries.
5. ETL operations and Parquet output.
6. Feature engineering and Random Forest regression with Spark MLlib.

---

## 2. Problem statement

Agricultural productivity depends on multiple factors, including crop type, cultivated area, weather conditions, soil nutrients, fertilizer use, and pesticide use. These variables are often stored in separate datasets and must be combined before meaningful analysis can be performed.

The project addresses four questions:

- How can crop, weather, and soil data be combined efficiently with PySpark?
- Which crops, states, and seasons contribute the most production or yield?
- How can the merged data be cleaned and stored for repeatable analysis?
- Can Spark ML estimate crop yield from categorical and numerical characteristics?

---

## 3. Objectives

The major objectives are:

- use Spark for scalable ingestion and distributed computation;
- perform RDD, DataFrame, and SQL operations on agricultural data;
- build a reusable ETL pipeline;
- create interpretable analytical outputs;
- train and evaluate a machine-learning regression model;
- document installation, execution, datasets, outputs, and limitations; and
- organize the work as a maintainable GitHub repository.

---

## 4. System architecture

### 4.1 High-level flow

```text
                         ┌──────────────────────┐
                         │   crop_yield.csv     │
                         └──────────┬───────────┘
                                    │ state + year
                         ┌──────────▼───────────┐
                         │ weather observations │
                         └──────────┬───────────┘
                                    │
                                    ▼
                            DataFrame inner join
                                    │
                         ┌──────────▼───────────┐
                         │  state_soil_data.csv │
                         └──────────┬───────────┘
                                    │ state
                                    ▼
                         Unified agriculture dataset
                                    │
           ┌────────────────────────┼─────────────────────────┐
           │                        │                         │
           ▼                        ▼                         ▼
      RDD analytics            Spark SQL                    EDA
           │                        │                         │
           └────────────────────────┼─────────────────────────┘
                                    ▼
                        Cleaning and deduplication
                                    ▼
                           Parquet data warehouse
                                    ▼
                        Spark ML feature pipeline
                                    ▼
                         Random Forest regression
                                    ▼
                 Metrics, predictions, and saved model
```

### 4.2 Main components

| Component | Location | Responsibility |
|---|---|---|
| Notebook | `notebooks/Smart_Agriculture_PySpark_Case_Study.ipynb` | Educational, cell-by-cell implementation |
| Pipeline module | `src/smart_agriculture.py` | Reusable end-to-end command-line workflow |
| Dataset downloader | `scripts/download_data.py` | Downloads the required CSV files |
| Dataset guide | `data/README.md` | Lists dataset links and expected fields |
| Outputs | `outputs/` | Stores analytics, EDA, SQL, and prediction artifacts |
| Models | `models/` | Stores the trained Spark ML pipeline |
| Documentation | `docs/` | Contains reports, screenshots, data dictionary, and Git history |

---

## 5. Dataset description

### 5.1 Crop-yield dataset

The crop dataset is the central fact table. Each record describes crop activity for a state, year, and season.

| Column | Type | Description |
|---|---|---|
| `crop` | string | Crop name |
| `year` | integer | Observation year |
| `season` | string | Agricultural season |
| `state` | string | Indian state or territory |
| `area` | double | Cultivated area |
| `production` | numeric | Total crop production |
| `fertilizer` | double | Fertilizer-use indicator |
| `pesticide` | double | Pesticide-use indicator |
| `yield` | double | Yield value and machine-learning target |

### 5.2 Weather dataset

The weather dataset provides annual state-level measurements.

| Column | Description |
|---|---|
| `state` | State name |
| `year` | Observation year |
| `avg_temp_c` | Average temperature in degrees Celsius |
| `total_rainfall_mm` | Total annual rainfall in millimetres |
| `avg_humidity_percent` | Average humidity percentage |

### 5.3 Soil dataset

The soil dataset provides state-level nutrient and pH indicators.

| Column | Description |
|---|---|
| `state` | State name |
| `N` | Nitrogen indicator |
| `P` | Phosphorus indicator |
| `K` | Potassium indicator |
| `pH` | Soil pH indicator |

### 5.4 Join strategy

The crop and weather datasets are joined using `state` and `year`. The soil dataset is then joined using `state`.

```python
merged = crop.join(weather, ["state", "year"], "inner").join(soil, "state", "inner")
```

Inner joins are used so that every merged record has matching crop, weather, and soil information. This choice may remove crop records that have no matching weather or soil record, so row counts should be checked after joining.

---

## 6. Processing methodology

### 6.1 Spark initialization

A Spark session is created with a descriptive application name. The modular pipeline also reduces the default number of shuffle partitions for a practical local run.

```python
SparkSession.builder \
    .appName("SmartAgriculture") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()
```

### 6.2 Data ingestion

CSV files are loaded with headers and inferred schemas. The pipeline validates all required files before launching the main analysis.

Key validation benefit: missing-file problems are reported with a clear instruction to run the data-download script.

### 6.3 RDD analysis

The crop DataFrame is converted to an RDD to demonstrate low-level distributed operations.

Operations include:

- counting crop records;
- mapping each row to a `(state, production)` pair;
- summing production with `reduceByKey`;
- sorting states by total production; and
- saving a top-state summary to JSON.

RDD processing is included for educational comparison. For most structured analytics, DataFrames and Spark SQL are generally more concise and allow Spark's optimizer to improve execution.

### 6.4 DataFrame analysis

After joining the datasets, the project uses DataFrame operations to:

- select important columns;
- group observations by state;
- calculate average yield;
- cache the merged DataFrame; and
- register a temporary SQL view named `agri`.

Caching is useful because the merged dataset is reused by SQL, ETL, EDA, and machine-learning stages.

### 6.5 Spark SQL

Three main SQL queries are executed:

**Production by crop**

```sql
SELECT crop, SUM(production) AS production
FROM agri
GROUP BY crop
ORDER BY production DESC
```

**Average yield by state**

```sql
SELECT state, AVG(yield) AS avg_yield
FROM agri
GROUP BY state
ORDER BY avg_yield DESC
```

**Production by season**

```sql
SELECT season, SUM(production) AS total
FROM agri
GROUP BY season
ORDER BY total DESC
```

Each query is exported to a CSV result directory under `outputs/sql/`.

### 6.6 Exploratory data analysis

The EDA stage creates:

- a histogram of crop-yield values; and
- a correlation matrix for numerical columns.

The implementation converts the merged Spark DataFrame to a Pandas DataFrame. This is convenient for the case-study dataset but should be avoided for datasets larger than driver memory. A production-scale alternative would calculate aggregates in Spark and sample only the rows needed for plotting.

### 6.7 ETL and warehouse output

The ETL stage:

1. removes duplicate rows;
2. fills missing numeric values with zero; and
3. writes the cleaned dataset to Parquet.

Parquet is used because it is columnar, compressed, and optimized for analytical workloads in Spark.

### 6.8 Machine-learning pipeline

Categorical fields:

- `crop`
- `state`
- `season`

Each categorical field is transformed using `StringIndexer` followed by `OneHotEncoder`.

Numerical fields:

- `year`
- `area`
- `production`
- `fertilizer`
- `pesticide`
- `avg_temp_c`
- `total_rainfall_mm`
- `avg_humidity_percent`
- `N`, `P`, `K`
- `pH`

A `VectorAssembler` combines encoded categorical variables and numerical variables into a single `features` column. A Random Forest regressor with 100 trees predicts `yield`.

The data is divided into 80% training and 20% testing sets using seed `42`.

---

## 7. Model evaluation

The supplied notebook contains the following saved evaluation values:

| Metric | Value | Interpretation |
|---|---:|---|
| R² | 0.9732952468 | Proportion of target variation explained by the model |
| RMSE | 135.6057254421 | Error measure that penalizes larger errors more strongly |
| MAE | 15.3017466571 | Average absolute prediction error |

### 7.1 Important leakage warning

The feature list includes `production` while the label is `yield`. Agricultural yield is commonly calculated from production and cultivated area. Therefore, including production may reveal information that is mathematically close to the target and inflate the reported metrics.

For a more realistic forecasting model:

- remove `production` and any direct derivatives of the target;
- train only on information available before harvest;
- use a time-based split instead of a random split; and
- test generalization on held-out states or future years.

---

## 8. Installation and execution

### 8.1 Requirements

- Python 3.10–3.12 recommended
- Java 11 or Java 17 recommended
- Git
- 4 GB RAM or more for a comfortable local run

### 8.2 Environment setup

```bash
git clone https://github.com/<your-username>/smart-agriculture-pyspark.git
cd smart-agriculture-pyspark
python -m venv .venv
```

Activate the environment and install packages:

```bash
# Windows PowerShell
.venv\Scripts\Activate.ps1

# macOS/Linux
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 8.3 Download data

```bash
python scripts/download_data.py
```

### 8.4 Run the command-line pipeline

```bash
python src/smart_agriculture.py --data-dir data/raw --output-dir outputs
```

Optional switches:

```bash
python src/smart_agriculture.py --skip-eda
python src/smart_agriculture.py --skip-ml
python src/smart_agriculture.py --skip-eda --skip-ml
```

### 8.5 Run the notebook

```bash
jupyter lab notebooks/Smart_Agriculture_PySpark_Case_Study.ipynb
```

Run all cells sequentially.

---

## 9. Output specification

| Output | Format | Purpose |
|---|---|---|
| `outputs/rdd_summary.json` | JSON | Crop row count and top states by production |
| `outputs/sql/crop_production/` | CSV folder | Total production by crop |
| `outputs/sql/state_average_yield/` | CSV folder | Average yield by state |
| `outputs/sql/season_production/` | CSV folder | Total production by season |
| `outputs/yield_distribution.png` | PNG | Yield histogram |
| `outputs/correlation_matrix.csv` | CSV | Numerical correlation matrix |
| `outputs/agri_warehouse/` | Parquet | Cleaned merged data |
| `outputs/model_metrics.json` | JSON | R², RMSE, and MAE |
| `outputs/predictions/` | Parquet | Actual and predicted yield values |
| `models/random_forest_pipeline/` | Spark model | Saved transformation and regression pipeline |

---

## 10. Output screenshots

### 10.1 Dataset schema and preview

![Dataset preview](images/01_dataset_preview.png)

### 10.2 Yield distribution

![Yield distribution](images/02_yield_distribution.png)

### 10.3 Spark SQL results

![Spark SQL results](images/03_sql_results.png)

### 10.4 Random Forest metrics

![Model metrics](images/04_model_metrics.png)

---

## 11. Code quality and repository organization

The reusable pipeline separates major tasks into functions:

- `create_spark()`
- `validate_files()`
- `load_data()`
- `merge_data()`
- `run_rdd_analysis()`
- `run_sql_analysis()`
- `run_eda()`
- `write_warehouse()`
- `train_model()`
- `main()`

This structure improves readability, testing, error reporting, and reuse compared with a single notebook-only implementation.

The repository also contains multiple meaningful Git commits to show project progression from initial structure to data setup, source code, documentation, and final packaging.

---

## 12. Limitations

1. **Target leakage:** `production` may leak information about `yield`.
2. **Random train/test split:** a random split may place similar state-year patterns in both sets.
3. **State-level soil values:** soil conditions can vary greatly within a state.
4. **Schema inference:** automatically inferred CSV types can vary if source data changes.
5. **Pandas conversion:** `toPandas()` is not safe for very large merged datasets.
6. **Zero-value imputation:** filling missing data with zero may not be statistically appropriate for every field.
7. **Inner joins:** unmatched records are discarded.
8. **No hyperparameter tuning:** the Random Forest uses a fixed basic configuration.
9. **No model-explainability stage:** feature importances and local explanations are not exported.

---

## 13. Recommended improvements

- Define explicit Spark schemas instead of relying on `inferSchema`.
- Add automated validation for ranges, missing values, duplicate keys, and join coverage.
- Replace blanket zero imputation with column-specific strategies.
- Remove leakage-prone features and compare multiple feature sets.
- Use time-based and state-held-out validation.
- Add cross-validation and parameter tuning.
- Export feature importance and residual plots.
- Add unit tests for data validation, joining, SQL, and output creation.
- Add continuous integration with GitHub Actions.
- Containerize Spark and Java dependencies with Docker.
- Track experiments with MLflow.
- Partition the Parquet warehouse by year or state for larger-scale analysis.

---

## 14. Troubleshooting guide

### Java is not detected

Check:

```bash
java -version
```

Install Java 11 or Java 17 and configure `JAVA_HOME`.

### Required CSV file is missing

Run:

```bash
python scripts/download_data.py
```

Verify the filenames inside `data/raw/`.

### Python cannot import PySpark

Activate the virtual environment and reinstall requirements:

```bash
pip install -r requirements.txt
```

### The driver runs out of memory

Use `--skip-eda`, because the EDA stage calls `toPandas()`.

### Existing output directory causes conflicts

The pipeline uses overwrite mode for Spark outputs. Confirm that no other program has locked the output directory, particularly on Windows.

### Metrics differ after rerunning

Small changes can result from Spark, Java, Python, and package versions. The split seed is fixed, but execution details can still vary.

---

## 15. Reproducibility and verification

The notebook, modular source code, dataset downloader, dependency file, and execution instructions are included to support reproducibility.

The screenshot images and model values in the repository were obtained from saved notebook outputs. The repository-packaging environment did not run the complete Spark pipeline against the raw source datasets. Users should execute the notebook or command-line pipeline locally to regenerate and verify all outputs.

---

## 16. Conclusion

The Smart Agriculture project demonstrates an end-to-end PySpark workflow that moves from raw CSV ingestion to distributed analytics, SQL reporting, Parquet ETL, and machine-learning prediction. Its modular structure makes the notebook easier to reproduce, review, extend, and publish on GitHub.

The most important next step is to improve experimental validity by removing target leakage and evaluating the model on future years or unseen states. With stronger validation and data-quality controls, the project can serve as a foundation for a more realistic agricultural decision-support system.
