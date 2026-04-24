# Big Data Lab 5 - Spark Word Filtering

This project contains the solution for Lab 5 of the Big Data course.

## Objective

The goal of this lab is to use **Apache Spark** to process the output generated in Lab 1, where each line is in the format:

word\tfreq

where:
- `word` is a token
- `freq` is the number of occurrences of that word

## Tasks

### Task 1
Filter the input data and keep only the lines whose word starts with the prefix:

`ho`

Then compute and print:
- the number of selected lines
- the maximum frequency (`maxfreq`) among the selected lines

### Task 2
Among the lines selected in Task 1, keep only those having:

`freq > 0.8 * maxfreq`

Then:
- count the selected lines
- save only the selected words (without frequency), one per line, into an output folder

## Files

- `lab5_spark.py` → main PySpark solution
- `results_example.txt` → example of expected output
- `README.md` → project description

## Input path

Cluster shared folder:

```python
/share/students/bigdata/Dati/Lab2/OutputFolderLab1/