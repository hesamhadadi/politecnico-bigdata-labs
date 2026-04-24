# Politecnico di Torino — Big Data Labs

A consolidated collection of lab exercises from the **Distributed Architectures for Big Data Processing and Analytics** course at Politecnico di Torino (M.Sc. Data Science).

Each lab explores a different aspect of big data processing with Hadoop MapReduce and Apache Spark.

## Labs

| Lab | Folder | Topic | Stack |
|-----|--------|-------|-------|
| **1** | [`lab1-hadoop-wordcount/`](./lab1-hadoop-wordcount) | Classic word-count across documents | Java · Hadoop MapReduce |
| **4** | [`lab4-normalized-ratings/`](./lab4-normalized-ratings) | Normalize Amazon Fine Food ratings to remove per-user rating bias | Java · Hadoop · Maven |
| **5a** | [`lab5-spark-wordfilter/`](./lab5-spark-wordfilter) | Filter the output of Lab 1 by a word prefix (e.g. `ho`) using Spark RDDs/DataFrames | Python · PySpark · Jupyter |
| **5b** | [`lab5-spark/`](./lab5-spark) | Additional Spark exercises (DataFrame API, transformations, actions) | Python · PySpark |

## Course

- **Course:** Distributed Architectures for Big Data Processing and Analytics
- **Program:** M.Sc. in Data Science
- **University:** Politecnico di Torino
- **Academic year:** 2025–2026

## Stack

- **Hadoop MapReduce** (Java, Hadoop client 2.6.0-cdh5.14.0)
- **Apache Spark** (Python / PySpark)
- **Maven** for Java builds

## Running the Labs

Each sub-folder has its own `README.md` with specific build & run instructions. In general:

**Java / Hadoop labs:**
```bash
cd lab1-hadoop-wordcount   # or lab4-normalized-ratings
mvn package                # where pom.xml is present
hadoop jar target/*.jar <MainClass> <input-path> <output-path>
```

**PySpark labs:**
```bash
cd lab5-spark-wordfilter
spark-submit lab5_spark.py
# or open Untitled2.ipynb in Jupyter
```

## Author

Hesam Hadadi — M.Sc. Data Science, Politecnico di Torino.

---

> This repository consolidates four previously separate lab repositories (`hadoopmapreduce`, `data-warehousing-big-data`, `bigdata-lab5-spark-wordfilter`, `lab5-spark`) into a single organized project.
