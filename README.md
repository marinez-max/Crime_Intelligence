### 1. Data Loading and Quality Assessment

#### 1.1 Dataset Overview

The project uses the public *Crimes – 2001 to Present* dataset published by the City of Chicago. For this analysis, we selected records covering five complete years, from January 1, 2021, to December 31, 2025.

The dataset contains:

- **Total records:** 1,211,621
- **Total columns:** 22
- **Selected period:** 2021–2025
- **Original format:** CSV
- **Processed formats:** CSV and Parquet

#### 1.2 Data Loading and Schema Definition

The dataset was loaded using Apache Spark and its DataFrame API. An explicit schema containing the 22 dataset columns was defined to ensure consistent column names and controlled data ingestion.

The raw columns were initially read as strings to preserve their original values. Appropriate data types, such as timestamps, integers, booleans and doubles, are applied during the transformation stage.

#### 1.3 Missing Value Analysis

A missing-value analysis was performed on all 22 columns.

| Column | Missing Values |
|---|---:|
| X Coordinate | 20,376 |
| Y Coordinate | 20,376 |
| Latitude | 20,376 |
| Longitude | 20,376 |
| Location | 20,376 |
| Location Description | 6,457 |
| Community Area | 113 |
| Ward | 25 |

All remaining columns contain no missing values.

Geographical fields account for the largest number of missing values. These records remain useful for temporal and categorical analysis, although they cannot be accurately represented on a geographical map.

#### 1.4 Duplicate Detection

The `ID` column was used as the unique record identifier.

The duplicate detection process returned **zero duplicate IDs** among the 1,211,621 records.

Therefore, no records were removed because of duplicate identifiers.

#### 1.5 Date Validation

The original date column was converted into a timestamp using Spark's `to_timestamp()` function.

The validation produced the following results:

| Indicator | Result |
|---|---|
| Invalid dates | 0 |
| Earliest date | 2021-01-01 10:00:00 |
| Latest date | 2025-12-31 09:41:00 |
| Records outside selected period | 0 |

All records belong to the selected five-year period, and all dates were successfully converted.

#### 1.6 Geographic Data Validation

Latitude and longitude values were checked against an approximate geographic bounding box for Chicago.

Two records were identified outside the selected geographic boundaries. Both had the same coordinates:

- Latitude: 36.619446
- Longitude: -91.686566

These records were flagged as potential geographical inconsistencies. They were retained in the dataset because an automatic deletion could remove potentially useful information.

Additionally, 20,376 records have missing geographic coordinates.

#### 1.7 Cleaning Rules and Their Impact

The following table summarizes the operations performed during data preparation.

| Cleaning Operation | Rule Applied | Impact |
|---|---|---|
| Schema definition | Explicitly define all 22 columns | Consistent data ingestion |
| Date conversion | Convert Date into timestamp | Enables temporal analysis |
| Missing-value detection | Identify null or empty values | Reveals incomplete fields |
| Duplicate detection | Check repeated IDs | No duplicates found |
| Date validation | Verify date conversion and selected period | No invalid or out-of-period records |
| Geographic validation | Flag coordinates outside approximate Chicago boundaries | Two records identified |
| Parquet conversion | Convert processed CSV into Parquet | More efficient storage |

No records were removed during these operations. The final dataset therefore retains all **1,211,621 records**.

#### 1.8 CSV and Parquet Comparison

The processed dataset was exported in both CSV and Parquet formats.

| Format | File Size |
|---|---:|
| CSV | Approximately 274.1 MB |
| Parquet | 72.35 MB |

Parquet reduced the storage requirement by approximately **73.6%** compared with CSV.

The Parquet file was successfully read and verified, returning the expected dimensions of 1,211,621 rows and 22 columns.

#### 1.9 Conclusion

The data-quality assessment confirmed that the selected dataset is suitable for further analytical processing. All records have valid dates within the selected period, and no duplicate IDs were detected. Some geographical and descriptive fields contain missing values, while two records were flagged for potentially inconsistent coordinates.

These limitations were documented without automatically deleting records, preserving the original information for subsequent analysis.
# 2. Data Filtering and Exploration

## 2.1 Objective

The objective of this task is to explore the cleaned Chicago crime dataset using PySpark DataFrame filtering operations. Different conditions were applied to examine crime categories, geographical districts, dates, hours, and unusual records.

The analysis covers five complete years, from 2021 to 2025, containing 1,211,621 recorded incidents.

## 2.2 Filtering Operations

Ten exploration questions were implemented.

| Question | Filtering condition | Result |
|---|---|---:|
| Q1 | Primary Type = THEFT | 268,944 |
| Q2 | Primary Type = BATTERY and Year = 2025 | 42,616 |
| Q3 | District = 8 | 77,366 |
| Q4 | Hour between 08:00 and 16:59 | 509,227 |
| Q5 | Arrest = True | 161,469 |
| Q6 | Weekdays versus weekends | See below |
| Q7 | Nighttime: 22:00–05:59 | 343,914 |
| Q8 | Comparison of 2021 and 2025 categories | Computed using PySpark |
| Q9 | Missing latitude or longitude | 20,376 |
| Q10 | Coordinates outside approximate Chicago boundaries | 2 |

## 2.3 Weekday and Weekend Analysis

The dataset was divided into weekdays and weekends using the day of the week extracted from the incident date.

| Day type | Recorded incidents | Percentage |
|---|---:|---:|
| Weekdays | 862,971 | 71.24% |
| Weekends | 348,650 | 28.76% |
| Total | 1,211,621 | 100% |

The results show that a larger proportion of recorded incidents occurred on weekdays. These figures represent raw incident counts and do not account for differences in population or activity levels.

## 2.4 Nighttime Crime Analysis

Nighttime was defined as the period from 22:00 to 05:59.

A total of 343,914 incidents were recorded during this period.

The ten most frequent categories were:

| Crime category | Count |
|---|---:|
| BATTERY | 69,135 |
| THEFT | 58,443 |
| CRIMINAL DAMAGE | 50,480 |
| MOTOR VEHICLE THEFT | 32,568 |
| ASSAULT | 23,161 |
| DECEPTIVE PRACTICE | 19,114 |
| OTHER OFFENSE | 18,036 |
| BURGLARY | 16,130 |
| ROBBERY | 16,094 |
| WEAPONS VIOLATION | 14,901 |

Battery was the most frequently recorded category during the selected nighttime hours.

## 2.5 Comparison of Crime Categories

The analysis compares crime categories across two pairs of complete years:

- First period: 2021–2022.
- Second period: 2024–2025.

It also compares the individual years 2021 and 2025.

The purpose is to identify changes in the distribution of recorded crime categories across comparable periods. The results are generated using PySpark groupBy and aggregation operations.

## 2.6 Missing Geographical Coordinates

The geographical quality check identified 20,376 records with at least one missing coordinate (latitude or longitude).

This represents approximately 1.68% of the complete dataset.

Missing coordinates can limit geographical analysis and prevent some records from being represented accurately on maps.

## 2.7 Geographical Inconsistencies

Approximate geographical boundaries were used to identify potentially inconsistent coordinates:

- Latitude: 41.6 to 42.1.
- Longitude: -88.0 to -87.4.

Two records were identified outside these boundaries:

| ID | Date | Category | Latitude | Longitude |
|---|---|---|---:|---:|
| 12852880 | 2022-10-07 | DECEPTIVE PRACTICE | 36.619446 | -91.686566 |
| 12848210 | 2022-10-02 | ROBBERY | 36.619446 | -91.686566 |

These records were flagged for further investigation rather than automatically deleted, since geographical inconsistencies require verification.

## 2.8 Extreme Cases: Blocks with the Highest Recorded Counts

The top 20 blocks were identified by grouping records according to the Block field and counting the incidents.

The three highest-count blocks were:

| Block | Recorded incidents |
|---|---:|
| 001XX N STATE ST | 3,072 |
| 0000X W TERMINAL ST | 2,580 |
| 0000X N STATE ST | 1,806 |

These results identify blocks with high recorded incident volumes. They should not be interpreted as population-adjusted crime rates or proof of underlying causes.

## 2.9 Interpretation and Limitations

The filtering operations demonstrate how PySpark can isolate records using multiple conditions and aggregate large datasets efficiently.

However, the results have several limitations:

- The dataset contains reported and recorded incidents, not every crime that may have occurred.
- Missing geographical coordinates reduce the completeness of spatial analysis.
- Unusual coordinates may result from recording or data-quality issues.
- Raw incident counts do not account for population differences between districts.
- Observed changes do not establish causal relationships.

Therefore, the results should be interpreted as patterns in recorded incidents rather than complete measurements of criminal activity.

## 2.10 Conclusion

Task 2 explored the Chicago crime dataset through multiple filtering and aggregation operations. The analysis examined crime categories, districts, time periods, weekdays, weekends, nighttime incidents, and geographical inconsistencies. It also identified blocks with the highest recorded incident counts. These findings provide a foundation for the more detailed statistical analysis and comparisons developed in the following tasks.
### Comparison Between 2021–2022 and 2024–2025

To identify changes in crime patterns, we compared two periods: 2021–2022 and 2024–2025.

| Period | Total Incidents |
|---|---:|
| 2021–2022 | 450,037 |
| 2024–2025 | 497,675 |

The total number of recorded incidents increased by 47,638, representing approximately 10.59%.

**Main findings:**

- Theft remained the leading crime category, increasing from 95,699 to 115,716 incidents.
- Battery increased from 81,417 to 88,808 incidents.
- Criminal Damage increased from 52,286 to 54,762 incidents.
- Motor Vehicle Theft increased from 32,070 to 38,950 incidents.
- Deceptive Practice decreased from 35,218 to 31,926 incidents.
- Narcotics appeared among the ten most frequent categories in the second period.

**Interpretation:**

The comparison reveals changes in the distribution and volume of recorded incidents between the two periods. Theft and Battery remained the two dominant categories. However, these results should be interpreted carefully because recorded crime counts can be influenced by reporting practices, classification changes, and other external factors.

This analysis describes recorded incidents and does not establish the causes of the observed changes.
### Task 3 — Crime Indicators and Statistical Analysis

This task analyzes the distribution of recorded incidents across crime categories, police districts, years, months, and days of the week. Percentages are calculated using the total number of records (1,211,621) as the denominator.

#### 3.1 Distribution by Crime Category

| Crime Category | Incidents | Percentage |
|---|---:|---:|
| Theft | 268,944 | 22.20% |
| Battery | 214,533 | 17.71% |
| Criminal Damage | 137,146 | 11.32% |
| Assault | 108,859 | 8.98% |
| Motor Vehicle Theft | 100,278 | 8.28% |

Theft is the most frequent category, followed by Battery and Criminal Damage. These three categories account for approximately 51.23% of all records.

#### 3.2 Distribution by District

| District | Incidents | Percentage |
|---|---:|---:|
| 8 | 77,366 | 6.39% |
| 6 | 72,726 | 6.00% |
| 12 | 72,493 | 5.98% |
| 11 | 68,629 | 5.66% |
| 4 | 68,363 | 5.64% |

District 8 has the highest recorded incident count. Districts 31 and 61 have unusually low counts and require further verification using reference data.

#### 3.3 Distribution by Year

| Year | Incidents | Percentage |
|---|---:|---:|
| 2021 | 209,489 | 17.29% |
| 2022 | 240,548 | 19.85% |
| 2023 | 263,909 | 21.78% |
| 2024 | 259,718 | 21.44% |
| 2025 | 237,957 | 19.64% |

Recorded incidents increased between 2021 and 2023, reaching their highest level in 2023, followed by a decline in 2024 and 2025.

#### 3.4 Distribution by Month

| Month | Incidents | Percentage |
|---|---:|---:|
| January | 91,337 | 7.54% |
| February | 83,635 | 6.90% |
| March | 96,379 | 7.95% |
| April | 94,991 | 7.84% |
| May | 104,127 | 8.59% |
| June | 107,114 | 8.84% |
| July | 112,741 | 9.30% |
| August | 109,849 | 9.07% |
| September | 107,944 | 8.91% |
| October | 109,551 | 9.04% |
| November | 98,209 | 8.11% |
| December | 95,744 | 7.90% |

July has the highest recorded incident count, while February has the lowest.

#### 3.5 Distribution by Day of the Week

Spark uses the following numbering: Sunday = 1 and Saturday = 7.

| Day | Incidents | Percentage |
|---|---:|---:|
| Sunday | 172,351 | 14.22% |
| Monday | 173,368 | 14.31% |
| Tuesday | 170,751 | 14.09% |
| Wednesday | 171,434 | 14.15% |
| Thursday | 169,562 | 13.99% |
| Friday | 177,856 | 14.68% |
| Saturday | 176,299 | 14.55% |

The daily distribution is relatively balanced, with Friday having the highest count.

#### 3.6 Additional Indicators

| Indicator | Count / Percentage |
|---|---:|
| Total incidents | 1,211,621 |
| Records with an arrest | 161,469 (13.33%) |
| Domestic incidents | 233,? |

**Interpretation:** The analysis identifies the most frequent crime categories and the temporal and geographical distribution of recorded incidents. These are descriptive statistics based on raw counts, not population-adjusted crime rates. Differences may also reflect reporting practices and data collection limitations.
### Task 4 — Data Integration and Joins

This task enriches the crime dataset by joining it with two official Chicago reference datasets:

- Police Districts: provides district numbers and district names.
- Community Areas: provides community area numbers and their corresponding names.

#### 4.1 Join Results

| Indicator | Result |
|---|---:|
| Original crime records | 1,211,621 |
| Police district reference records | 23 |
| Community area reference records | 77 |
| Records after district join | 1,211,621 |
| Records after community area join | 1,211,621 |

Both joins used LEFT JOIN operations to preserve all original crime records.

#### 4.2 Data Quality After Joining

| Issue | Records |
|---|---:|
| Unmatched district records (District 61) | 1,576 |
| Unmatched community area records (Area 0) | 1,596 |

District 31 successfully matched the reference name 31ST. District 61 did not have a corresponding entry in the downloaded district reference dataset.

Community Area 0 also had no matching reference name. These records were retained rather than deleted.

#### 4.3 Crime Distribution by Community Area

| Community Area | Incidents |
|---|---:|
| Austin | 61,505 |
| Near North Side | 52,847 |
| Near West Side | 48,223 |
| South Shore | 41,252 |
| Loop | 40,395 |

Austin had the highest recorded incident count among the community areas.

#### 4.4 Conclusion

The integration process successfully added geographical labels to the crime records while preserving the original dataset size. The unmatched district and community area codes were identified for further investigation.

This enrichment makes geographical analysis easier and prepares the dataset for more advanced comparisons between districts and community areas.
## Task 5 — SQL Analysis with Spark SQL

This task uses Spark SQL to perform advanced queries on the cleaned crime dataset stored in Parquet format.

**Dataset size:** 1,211,621 records.

### 1. Top 10 Police Districts

The first SQL query uses `GROUP BY`, `COUNT()` and `ORDER BY` to identify the districts with the highest number of reported incidents.

| District | Incidents |
|---:|---:|
| 8 | 77,366 |
| 6 | 72,726 |
| 12 | 72,493 |
| 11 | 68,629 |
| 4 | 68,363 |

### 2. Top Crime Categories per District

The second query uses a Common Table Expression (CTE) and the `ROW_NUMBER()` window function to rank crime categories within each district. The five most frequent categories are selected for each district.

### 3. Comparison Between Two Periods

The third query compares incident counts between 2021–2022 and 2024–2025 for each district.

Key findings:
- District 1 recorded the largest increase: **6,299 incidents**.
- District 12 increased by **5,806 incidents**.
- District 8 increased by **4,801 incidents**.
- District 11 recorded a decrease of **962 incidents**.

### 4. SQL and DataFrame API Comparison

The top 10 district results obtained using Spark SQL were compared with those obtained using the PySpark DataFrame API. Both approaches produced identical results.

**Conclusion:** Spark SQL provides a convenient way to perform structured analytical queries, grouping, filtering, ranking, and comparisons on large datasets.
## Task 7 — Window Functions

This task uses Apache Spark Window functions to analyze crime categories and changes in crime incidents across police districts.

### 1. Dominant Crime Categories per District

The `ROW_NUMBER()` function was used with a partition by district to rank crime categories according to their incident counts.

The five most frequent categories were identified for each district.

### 2. Comparison Between Periods

The `LAG()` function was used to retrieve the previous period's incident count and calculate changes between:

- 2021–2022
- 2024–2025

The analysis calculated the absolute difference and percentage change for each district.

### 3. Identification of Major Changes

The `DENSE_RANK()` function was applied to rank districts according to the absolute magnitude of their changes.

The largest increase was observed in District 1 (+6,299 incidents), followed by District 12 (+5,806) and District 8 (+4,801). District 11 recorded a decrease of 962 incidents.

### Generated Results

- `task7_dominant_categories.csv`
- `task7_period_changes.csv`
- `task7_largest_changes.csv`

### Window Functions Used

- `ROW_NUMBER()`: ranks categories within each district.
- `LAG()`: compares incident counts between consecutive periods.
- `DENSE_RANK()`: ranks districts according to the magnitude of their changes.
## Task 8 — Performance Experiments

### Objective

The objective of this task is to evaluate Apache Spark performance under different configurations and storage strategies. The experiments compare CSV and Parquet formats, temporal partitioning, caching, the number of partitions, and the physical execution plan.

### 1. CSV vs Parquet

The first experiment compares query execution times using CSV and Parquet formats on the same dataset containing 1,211,621 records.

| Format | Average execution time |
|---|---:|
| CSV | 6.095 seconds |
| Parquet | 0.962 seconds |

**Result:** Parquet was approximately 6.33 times faster than CSV.

This improvement is explained by Parquet's columnar storage format, which allows Spark to read only the required columns and use optimized data processing.

### 2. Temporal Partitioning

The dataset was partitioned according to the `Year` column. The experiment compared an unpartitioned Parquet dataset with a Parquet dataset partitioned by year.

PyArrow was used for both measurements to ensure a consistent comparison and avoid Windows Hadoop filesystem compatibility issues.

| Storage format | Average execution time |
|---|---:|
| Unpartitioned Parquet | 0.171 seconds |
| Year-partitioned Parquet | 0.099 seconds |

**Result:** Temporal partitioning improved query performance by approximately 1.73 times.

Partitioning allows the query engine to eliminate irrelevant year directories when filtering by year.

### 3. Cache Experiment

The same query was executed without caching and after caching the DataFrame in memory using `MEMORY_AND_DISK`.

| Configuration | Average execution time |
|---|---:|
| Without cache | 0.700 seconds |
| With cache | 1.804 seconds |

**Result:** Caching did not improve performance in this experiment. The cached execution was slower than the uncached execution.

This can be explained by cache materialization overhead and the relatively simple query workload. Caching is generally more useful when the same DataFrame is reused by multiple expensive operations.

### 4. Number of Partitions

The experiment evaluated four partition configurations.

| Number of partitions | Average execution time |
|---|---:|
| 2 | 1.280 seconds |
| 4 | 1.243 seconds |
| 8 | 1.318 seconds |
| 16 | 1.935 seconds |

**Result:** Four partitions provided the best execution time among the tested configurations.

Increasing the number of partitions does not necessarily improve performance. Excessive partitioning can introduce scheduling and data-processing overhead, particularly on a machine with limited resources.

### 5. Physical Execution Plan

The physical execution plan was generated using Spark's `explain()` method and saved to:

`results/task8_execution_plan.txt`

The main operations observed were:

- **FileScan parquet:** Reads the Parquet dataset.
- **Filter:** Selects records belonging to 2025.
- **HashAggregate:** Groups incidents by crime category and calculates their counts.
- **Exchange:** Redistributes data between partitions.
- **Sort:** Orders crime categories by descending count.
- **AdaptiveSparkPlan:** Allows Spark to optimize the execution plan dynamically.

The plan also shows that Spark reads only the required columns for this query.

### 6. Conclusion

The performance experiments demonstrate that storage format, partitioning strategy, caching, and partition count influence Apache Spark execution time.

The main observations are:

- Parquet significantly outperformed CSV, with a speed improvement of approximately 6.33 times.
- Partitioning by year improved the filtered query performance by approximately 1.73 times.
- Caching was not beneficial for the tested workload.
- Four partitions achieved the best result among the tested Spark partition configurations.
- The physical execution plan showed Spark's use of columnar reading, filtering, aggregation, data exchange, sorting, and adaptive execution.

Overall, the experiments highlight the importance of choosing appropriate storage formats and execution configurations according to the dataset, workload, and available hardware.

**Generated files:**
- `results/task8_performance_results.csv`
- `results/task8_execution_plan.txt`
- `results/partitioned_by_year/`
## Task 9 — Incident Pattern Analysis

### Objective

This task examines incident patterns across police districts and comparable periods. It compares category distributions, temporal profiles, and changes in recorded incident volumes.

The analysis compares two periods:
- 2021–2022
- 2024–2025

The year 2023 is excluded to maintain two comparable two-year periods.

A total of **947,712 recorded incidents** were included.

### 1. Dominant Categories by District

The five most frequent categories were identified for each district and period using Spark aggregation and window functions.

For 2024–2025, the leading categories were distributed as follows:

- Theft was the leading category in 14 districts.
- Battery was the leading category in 9 districts.
- Criminal Sexual Assault was the leading category in District 61.

Examples:
- District 18: Theft represented 40.62% of recorded incidents.
- District 19: Theft represented 38.61%.
- District 1: Theft represented 35.13%.
- District 3: Battery represented 21.76%.
- District 15: Battery represented 24.84%.

These percentages describe the composition of recorded incidents within each district, not the probability of an incident occurring.

### 2. Changes Between Comparison Periods

District-level volumes were compared between 2021–2022 and 2024–2025.

| District | 2021–2022 | 2024–2025 | Change |
|---|---:|---:|---:|
| 1 | 22,334 | 28,633 | +6,299 |
| 12 | 25,347 | 31,153 | +5,806 |
| 8 | 27,759 | 32,560 | +4,801 |
| 19 | 22,037 | 26,696 | +4,659 |
| 2 | 21,486 | 25,946 | +4,460 |
| 11 | 27,569 | 26,607 | -962 |

District 1 recorded the largest absolute increase, approximately 28.20%.

District 11 showed a decrease of approximately 3.49%.

Category shares were also compared. Some of the largest changes occurred in Districts 31 and 61. These districts have relatively small recorded volumes, making their percentages more sensitive to small changes in incident counts.

### 3. Hourly Distribution

The five hours with the largest recorded incident volumes across both comparison periods were:

| Hour | Incident count |
|---|---:|
| 00:00 | 71,554 |
| 12:00 | 55,325 |
| 15:00 | 50,439 |
| 17:00 | 50,321 |
| 16:00 | 49,378 |

Midnight recorded the highest volume in the combined comparison dataset.

These are descriptive patterns and should not be interpreted as evidence of the causes of incidents.

### 4. Weekday Distribution

| Day | Incident count | Share |
|---|---:|---:|
| Friday | 139,278 | 14.70% |
| Saturday | 137,975 | 14.56% |
| Monday | 136,444 | 14.40% |
| Wednesday | 134,216 | 14.16% |
| Sunday | 133,623 | 14.10% |
| Tuesday | 133,482 | 14.08% |
| Thursday | 132,694 | 14.00% |

Friday had the highest recorded volume, while Thursday had the lowest. The weekday distributions were relatively balanced.

### 5. Absolute Volumes and Relative Shares

The analysis uses two complementary measures:

- **Absolute volume:** the total number of recorded incidents.
- **Relative share:** the percentage of a district's recorded incidents belonging to a specific category.

These measures can produce different interpretations. A district may record a high number of incidents in a category but have a lower percentage for that category because its total recorded volume is also high.

Population-based crime rates would provide another perspective, but reliable population denominators for each district and comparison period were not available in the current reference datasets.

Consequently, this project does not claim to calculate population-based crime rates.

### 6. Limitations and Interpretation

Several limitations must be considered:

1. The dataset contains incidents reported to or recorded by the Chicago Police Department, not every incident that actually occurred.
2. Reporting behavior may differ between districts and over time.
3. Changes in classification and recording practices may influence the observed distributions.
4. Raw incident counts do not account for differences in district population.
5. Small recorded volumes can produce large percentage fluctuations.
6. The analysis identifies descriptive patterns and associations; it does not establish causal relationships or predict individual behavior.

Therefore, the results should be interpreted as an analysis of recorded incidents rather than an exhaustive measurement of crime.

### 7. Conclusion

The specialized analysis reveals differences in incident composition between districts, identifies districts with substantial changes between comparable periods, and highlights temporal variations by hour and weekday.

Combining absolute counts with relative shares provides a more informative description than relying on volumes alone.

The findings also demonstrate the importance of considering data quality, population differences, reporting behavior, and classification practices when interpreting crime-related datasets.

**Generated files:**

- `results/task9_dominant_categories.csv`
- `results/task9_category_share_changes.csv`
- `results/task9_district_changes.csv`
- `results/task9_hourly_profiles.csv`
- `results/task9_weekday_profiles.csv`
- `results/task9_overall_category_shares.csv`
This project was realized by :
Benayache Marinez
Zerrouki Hana
Zabouche Ikram 
