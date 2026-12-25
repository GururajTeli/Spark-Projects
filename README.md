# San Francisco Fire Calls Analysis

A micro project that uses PySpark DataFrames and Spark SQL to explore San Francisco Fire Department calls for service.

## Key terms

- **Apache Spark:** An engine for processing large datasets across multiple machines.
- **PySpark:** The Python API for Spark.
- **DataFrame:** A distributed table with named columns.
- **Temporary view:** A DataFrame registered under a name so it can be queried with SQL.

## Dataset

San Francisco Fire Department Calls for Service, available in Databricks:

```text
/databricks-datasets/learning-spark-v2/sf-fire/sf-fire-calls.csv
```

## Data preparation

- Load the CSV with a header row and inferred schema.
- Standardize column names by removing spaces (`Call Number` → `CallNumber`).
- Convert `AvailableDtTm` from string to timestamp.
- Round `Delay` to two decimal places.

## Questions answered

1. How many distinct types of calls were made? (SQL and DataFrame approaches)
2. What are those call types?
3. Which responses were delayed by more than 5 minutes?
4. What was the most common call type?
5. Which zip codes accounted for the most common calls?
6. Which neighborhoods are in zip codes 94102 and 94103?
7. What are the total alarms, and the average, minimum and maximum response delay?
8. How many distinct years of data are in the dataset?
9. Which week of 2018 had the most fire calls?
10. Which neighborhood had the worst response time in 2018?

## Skills practiced

Reading CSV files, renaming and converting columns, filtering, grouping, aggregating, sorting, date functions and Spark SQL.

## How to run

1. Sign in to a Databricks workspace.
2. Import the script or paste it into a Python notebook.
3. Attach the notebook to running compute.
4. Run the code from top to bottom.

The script relies on the `spark` session, `display()` and the sample dataset that Databricks provides, so it won't run as is on a local machine.

## Known issue

`CallDate` is still a string in `MM/dd/yyyy` format, so the date functions used in questions 8–10 can return empty or incorrect results, or raise an error. Convert it with `to_date("CallDate", "MM/dd/yyyy")` before running them.
