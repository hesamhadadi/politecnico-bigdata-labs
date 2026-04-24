# Lab 4 — Hadoop MapReduce: Normalized Average Ratings

**Course:** Distributed Architectures for Big Data Processing and Analytics  
**University:** Politecnico di Torino  
**Dataset:** Amazon Fine Food Reviews

---

## 📌 Problem Description

Users rate products on a scale of 1–5 stars, but different users have different rating tendencies. Some users rarely give below 4 stars; others consider 3 stars a great review. To fairly compare products, we need to **remove user bias** by normalizing each user's ratings.

### Example

Raw ratings matrix (columns = users, rows = products):

|    | A1 | A2 | A3 | A4 | A5 |
|----|----|----|----|----|-----|
| B1 |    | 5  |    |    | 1   |
| B2 |    |    | 3  |    |     |
| B3 |    | 5  |    | 4  | 5   |  ← wait, see PDF
| B4 |    |    |    | 5  |     |
| B5 |    | 5  |    | 2  | 3   |

After subtracting each user's mean from their ratings:

|    | A1 | A2 | A3 | A4   | A5    |
|----|----|----|----|----- |-------|
| B1 |    | 0  |    |      | -1.67 |
| B2 |    |    | 0  |      |       |
| B3 |    | 0  |    | 1    | 1.33  |
| B4 |    |    |    | 1    |       |
| B5 |    | 0  |    | -2   | 0.33  |

Final normalized average rating per product:

| Product | Normalized Avg Rating |
|---------|-----------------------|
| B1      | -0.56                 |
| B2      |  0.0                  |
| B3      |  0.58                 |
| B4      |  1.0                  |
| B5      | -0.56                 |

---

## 🏗️ Architecture — Two MapReduce Jobs

```
CSV Input
    │
    ▼
┌─────────────────────────────────────────┐
│  JOB 1 — Per-User Normalization         │
│                                         │
│  Mapper1:                               │
│    in:  CSV line                        │
│    out: (UserId) → "ProductId:Score"    │
│                                         │
│  Reducer1:                              │
│    in:  (UserId) → ["P:S", "P:S", ...]  │
│    • compute mean score for this user   │
│    • for each product: emit score-mean  │
│    out: (ProductId) → normalizedScore   │
└─────────────────────────────────────────┘
    │
    ▼  intermediate output
    │
    ▼
┌─────────────────────────────────────────┐
│  JOB 2 — Average per Product            │
│                                         │
│  Mapper2:                               │
│    in:  "ProductId\tnormalizedScore"    │
│    out: (ProductId) → normalizedScore   │
│                                         │
│  Reducer2:                              │
│    in:  (ProductId) → [ns, ns, ns, ...] │
│    • compute average of all ns values   │
│    out: (ProductId) → avgNormRating     │
└─────────────────────────────────────────┘
    │
    ▼
Final Output: ProductId  avgNormalizedRating
```

### Key Design Decision
The matrix is **sparse** — users rate only a small fraction of all products. Following the hint in the lab spec, each user's full list of ratings is held **in memory** inside Reducer1. This avoids emitting redundant intermediate (key, value) pairs across the network.

---

## 📁 Project Structure

```
Lab4_Skeleton/
├── pom.xml
└── src/main/java/it/polito/bigdata/hadoop/lab/
    ├── DriverBigData.java      # Configures and chains Job1 + Job2
    ├── MapperBigData1.java     # Parses CSV → (UserId, "ProductId:Score")
    ├── ReducerBigData1.java    # Per-user normalization → (ProductId, normScore)
    ├── MapperBigData2.java     # Passes through Job1 output
    └── ReducerBigData2.java    # Averages normalized scores per product
```

---

## 💻 Code Walkthrough

### MapperBigData1
Reads each CSV line and emits `(UserId, "ProductId:Score")`.  
Skips the header row and any malformed lines.

```
Input line:  1,B001E4KFGO,A3SGXH7AUHU8GW,...,5,...
Output:      key="A3SGXH7AUHU8GW"   value="B001E4KFGO:5.0"
```

### ReducerBigData1
Receives all `(ProductId, Score)` pairs for one user.  
Computes the user's **mean score**, then emits `(ProductId, score − mean)` for each rated product.

```
Input:   key="A2"   values=["B1:5", "B3:5", "B5:5"]
mean = (5+5+5)/3 = 5.0
Output:  ("B1", 0.0)  ("B3", 0.0)  ("B5", 0.0)
```

### MapperBigData2
Simply parses the tab-separated output of Job1 and re-emits `(ProductId, normalizedScore)`.

### ReducerBigData2
Receives all normalized scores for one product and computes their **average**.

```
Input:   key="B3"   values=[0.0, 1.0, 1.33]
Output:  ("B3", 0.777...)
```

---

## 🚀 How to Run

### Prerequisites
- Apache Hadoop (tested on CDH 5.14)
- Maven 3.x
- Java 8

### 1. Build
```bash
cd Lab4_Skeleton
mvn package
# → target/Lab4-1.0.0.jar
```

### 2. Run on sample dataset (for testing)
```bash
hadoop jar target/Lab4-1.0.0.jar \
  it.polito.bigdata.hadoop.lab.DriverBigData \
  1 \
  /share/students/bigdata/Dati/Lab4/ReviewsSample.csv \
  /tmp/lab4_inter \
  1 \
  /tmp/lab4_output
```

### 3. Check output
```bash
cat /tmp/lab4_output/part-r-00000
```

Expected output (matches the lab example):
```
B1   -0.5555...
B2    0.0
B3    0.5833...
B4    1.0
B5   -0.5555...
```

### 4. Run on full dataset
```bash
rm -rf /tmp/lab4_inter /tmp/lab4_output

hadoop jar target/Lab4-1.0.0.jar \
  it.polito.bigdata.hadoop.lab.DriverBigData \
  2 \
  /share/students/bigdata/Dati/Lab4/Reviews_cleaned.csv \
  /tmp/lab4_inter \
  2 \
  /tmp/lab4_output
```

### Driver Arguments
```
arg[0]  numReducers for Job1
arg[1]  input CSV path
arg[2]  intermediate output directory
arg[3]  numReducers for Job2
arg[4]  final output directory
```

---

## 📊 Results on Full Dataset

| Metric | Value |
|--------|-------|
| Input records (Job1 Map) | 568,454 |
| Unique users (Job1 Reduce groups) | 74,258 |
| Output products (Job2 Reduce output) | 74,258 |

---

## 📝 Input Format

File: `Reviews_cleaned.csv`

```
Id, ProductId, UserId, ProfileName, HelpfulnessNumerator,
HelpfulnessDenominator, Score, Time, Summary, Text
```

Fields used: `ProductId` (col 1), `UserId` (col 2), `Score` (col 6).

---

## 🔗 Dataset

- Full dataset: `/share/students/bigdata/Dati/Lab4/Reviews_cleaned.csv`  
- Sample dataset: `/share/students/bigdata/Dati/Lab4/ReviewsSample.csv`  
- Also available on [Google Drive](https://drive.google.com/file/d/1CY8KURQQcZULENtx65vhCBX0zV5R7hQQ/view?usp=sharing)
