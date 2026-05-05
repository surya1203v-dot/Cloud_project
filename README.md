# e-commerce-data-handling-with-Big-data
# Real-Time Data Pipeline with Customer 360

**Kafka → Spark → Data Lake → Hive (ETL) → Tableau**

---

##  Overview

This project demonstrates a complete **real-time data engineering pipeline** that ingests streaming data, processes it, performs ETL, and generates business insights.

The system supports:

* Real-time ingestion using **Apache Kafka**
* Stream processing using **Apache Spark**
* Storage in a **Data Lake**
* ETL and analytics using **Apache Hive**
* Visualization using **Tableau**
* Advanced analytics using a **Customer 360 model**

---

## Architecture

```
Producer → Kafka → Spark Streaming → Data Lake → Hive (ETL) → Tableau
                                  ↓
                           Customer 360 Model
```

---

##  Tech Stack

* **Kafka** – Streaming ingestion
* **Spark** – Stream processing
* **Hive** – Data warehouse (ETL + SQL)
* **Tableau** – Visualization
* **Python** – Producer + Spark code

---

## 🛠️ Setup Instructions

###  1. Install Dependencies

```bash
pip install kafka-python pyspark pandas faker
```

---

### 2. Install Java (Required for Spark)

```bash
brew install openjdk@17
```

---

###  3. Download Kafka

```bash
curl -L -O https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
tar -xvf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
```

---

## Running the Pipeline

### Terminal 1 – Start Zookeeper

```bash
cd kafka_2.13-3.7.0
bin/zookeeper-server-start.sh config/zookeeper.properties
```

---

### Terminal 2 – Start Kafka

```bash
cd kafka_2.13-3.7.0
bin/kafka-server-start.sh config/server.properties
```

---

### Terminal 3 – Create Topic

```bash
bin/kafka-topics.sh --create \
--topic ecommerce \
--bootstrap-server localhost:9092 \
--partitions 1 \
--replication-factor 1
```

---

##  Producer (Streaming Data)

### `producer.py`

```python
from kafka import KafkaProducer
import json, time, random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ["Phone", "Laptop", "Shoes"]

while True:
    data = {
        "user_id": random.randint(1, 100),
        "product": random.choice(products),
        "price": random.randint(1000, 50000)
    }
    producer.send("ecommerce", data)
    print("Sent:", data)
    time.sleep(1)
```

---

### Run Producer

```bash
python producer.py
```

---

##  Spark Streaming (ETL Processing)

### `spark_stream.py`

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Streaming").getOrCreate()

schema = StructType([
    StructField("user_id", IntegerType()),
    StructField("product", StringType()),
    StructField("price", IntegerType())
])

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "ecommerce") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

parsed.writeStream.format("csv") \
    .option("path", "data_lake/transactions") \
    .option("checkpointLocation", "data_lake/checkpoint") \
    .start().awaitTermination()
```

---

### Run Spark

```bash
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
spark_stream.py
```

---

## Data Lake Structure

```
data_lake/
 ├── transactions/
 │    ├── part-00000.csv
 │    └── _spark_metadata
 └── checkpoint/
```

---

##  Hive ETL Layer

### Start Hive Server

```bash
hive --service hiveserver2
```

---

###  Create Staging Table

```sql
CREATE TABLE staging_ecommerce (
  user_id INT,
  product STRING,
  price INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ',';
```

---

###  Load Data

```sql
LOAD DATA LOCAL INPATH 'data_lake/transactions' INTO TABLE staging_ecommerce;
```

---

###  Transform (ETL)

```sql
CREATE TABLE ecommerce_clean AS
SELECT * FROM staging_ecommerce WHERE price > 0;
```

---

###  Customer 360 Model

```sql
CREATE TABLE customer360_hive AS
SELECT
  user_id,
  SUM(price) AS total_spent,
  AVG(price) AS avg_spent
FROM ecommerce_clean
GROUP BY user_id;
```

---

##  Connect Hive to Tableau

### Step 1: Open Tableau

* Connect → **Hive**

### Step 2: Enter Details

* Server: `localhost`
* Port: `10000`

### Step 3: Select Tables

* `ecommerce_clean`
* `customer360_hive`

---

## Suggested Dashboards

* Revenue by Product
* Top Customers
* Customer Spending Trends
* Average Spending per User

---

## Cleanup

```bash
rm -rf /tmp/kafka-logs
rm -rf /tmp/zookeeper
rm -rf data_lake
```

---

##  Key Features

* Real-time streaming pipeline
* End-to-end ETL implementation
* Customer 360 analytics
* Scalable architecture
* Business intelligence visualization

---



