from pyspark.sql import SparkSession
import os
import shutil

spark = SparkSession.builder.appName("Lab5_DBD").getOrCreate()
sc = spark.sparkContext

# path to input and output
input_path = "SampleLocalFile (1).csv"
output_path = "output_lab5"

# delete output directory if it exists
if os.path.exists(output_path):
    shutil.rmtree(output_path)

# read input file
lines = sc.textFile(input_path)

# filter out the header line
parsed = (
    lines
    .map(lambda line: line.split("\t"))
    .filter(lambda x: len(x) == 2)
    .map(lambda x: (x[0], int(x[1])))
)

# -------------------
# TASK 1
# -------------------
filtered_ho = parsed.filter(lambda x: x[0].startswith("ho"))

num_selected_1 = filtered_ho.count()
maxfreq = filtered_ho.map(lambda x: x[1]).max()

print("TASK 1 RESULTS")
print("Number of selected lines:", num_selected_1)
print("Maximum frequency (maxfreq):", maxfreq)

# -------------------
# TASK 2
# -------------------
threshold = 0.8 * maxfreq

most_frequent = filtered_ho.filter(lambda x: x[1] > threshold)

num_selected_2 = most_frequent.count()

print("TASK 2 RESULTS")
print("Number of selected lines after both filters:", num_selected_2)


selected_words = most_frequent.map(lambda x: x[0])

# ذخیره خروجی
selected_words.saveAsTextFile(output_path)

print("Output saved in:", output_path)

spark.stop()