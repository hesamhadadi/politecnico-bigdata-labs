from pyspark.sql import SparkSession
import shutil
import os

# --------------------------------------------------
# Configuration
# --------------------------------------------------
# For the lab on the cluster:
# INPUT_PATH = "/share/students/bigdata/Dati/Lab2/OutputFolderLab1/"
# OUTPUT_PATH = "/share/students/bigdata/Dati/Lab5_Output"

# For local testing with the provided sample file:
INPUT_PATH = "SampleLocalFile.csv"
OUTPUT_PATH = "Lab5_Output"

PREFIX = "ho"


def parse_line(line):
    """
    Parse one line in the format: word\\tfreq
    Returns (word, freq) or None if the line is invalid.
    """
    parts = line.rsplit("\t", 1)
    if len(parts) != 2:
        return None

    word = parts[0].strip()
    freq_str = parts[1].strip()

    try:
        freq = int(freq_str)
        return (word, freq)
    except ValueError:
        return None


def remove_output_folder(path):
    """
    Remove output folder if it already exists.
    Works for local filesystem paths.
    """
    if os.path.exists(path):
        shutil.rmtree(path)


def main():
    spark = SparkSession.builder.appName("Lab5SparkWordFilter").getOrCreate()
    sc = spark.sparkContext

    # Optional cleanup (useful for local runs)
    remove_output_folder(OUTPUT_PATH)

    # Read input
    lines = sc.textFile(INPUT_PATH)

    # Convert each valid line to (word, freq)
    word_freq = (
        lines
        .map(parse_line)
        .filter(lambda x: x is not None)
    )

    # -------------------------
    # Task 1: filter by prefix
    # -------------------------
    prefix_filtered = word_freq.filter(lambda x: x[0].startswith(PREFIX)).cache()

    count_prefix = prefix_filtered.count()
    maxfreq = prefix_filtered.map(lambda x: x[1]).max()

    print("=== Task 1 Results ===")
    print(f"Number of selected lines: {count_prefix}")
    print(f"Maximum frequency (maxfreq): {maxfreq}")

    # -------------------------
    # Task 2: keep freq > 0.8 * maxfreq
    # -------------------------
    threshold = 0.8 * maxfreq

    most_frequent = prefix_filtered.filter(lambda x: x[1] > threshold).cache()

    count_final = most_frequent.count()

    print("\n=== Task 2 Results ===")
    print(f"Threshold (0.8 * maxfreq): {threshold}")
    print(f"Number of selected lines after second filter: {count_final}")

    # Save only words, one per line
    selected_words = most_frequent.map(lambda x: x[0])
    selected_words.saveAsTextFile(OUTPUT_PATH)

    print(f"Selected words saved to: {OUTPUT_PATH}")

    # Optional: print final words
    final_words = selected_words.collect()
    print("Final selected words:")
    for word in final_words:
        print(word)

    spark.stop()


if __name__ == "__main__":
    main()