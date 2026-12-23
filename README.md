# Real-Time Wikipedia Editing Monitor
### Streaming Analytics Using HyperLogLog (HLL)

A real-time Big Data analytics system that monitors editing activity on English Wikipedia using Apache Kafka, Apache Spark Structured Streaming, HyperLogLog (HLL), MongoDB, and Streamlit.

The project demonstrates how distributed streaming technologies and probabilistic data structures can be used to analyze high-volume event streams and estimate the number of unique contributors efficiently.

---

## Project Overview

Wikipedia receives continuous edits from human contributors and automated bots. Analyzing this activity in real time requires a scalable streaming architecture capable of processing events, aggregating statistics, and estimating distinct contributors.

This project collects live editing events from English Wikipedia, processes them through a Kafka and Spark streaming pipeline, and compares HyperLogLog estimates with exact distinct counting.

The results are stored in MongoDB and presented through an interactive Streamlit dashboard.

**Data source:** Wikimedia Recent Changes EventStreams API  
https://stream.wikimedia.org/v2/stream/recentchange

**Scope:** English Wikipedia only (`en.wikipedia.org`).

---

## System Architecture

```text
Wikimedia EventStreams API
          |
          v
    Scala Kafka Producer
          |
          v
    Apache Kafka
  (wikipedia-raw-events)
          |
          v
 Spark Structured Streaming
          |
          v
   Event Processing
   & Window Aggregation
          |
          v
  +----------------------+
  |                      |
  v                      v
Exact Distinct Count   HyperLogLog
  |                      |
  +----------+-----------+
             |
             v
       MongoDB Storage
             |
             v
      Streamlit Dashboard
```

---

## Technologies Used

| Technology | Purpose |
|---|---|
| Scala | Producer and streaming application development |
| Apache Kafka | Real-time event ingestion and message buffering |
| Apache Spark Structured Streaming | Stream processing and window-based aggregation |
| HyperLogLog (HLL) | Probabilistic distinct contributor estimation |
| MongoDB | Persistent storage of aggregated statistics |
| Python | Dashboard development |
| Streamlit | Interactive visualization |
| Pandas | Data manipulation |
| Plotly | Interactive charts |
| Wikimedia EventStreams | Live Wikipedia editing events |

---

## Main Features

### 1. Real-Time Event Collection
- Connects to Wikimedia Recent Changes EventStreams.
- Collects live editing events.
- Filters events to include English Wikipedia only.
- Publishes JSON events to a Kafka topic.

### 2. Stream Processing
- Reads events from Apache Kafka.
- Processes incoming events using Spark Structured Streaming.
- Uses event-time processing.
- Applies watermarks to handle late-arriving events.
- Performs time-windowed aggregations.

### 3. HyperLogLog Implementation
- Implements a custom HyperLogLog algorithm in Scala.
- Estimates the number of unique Wikipedia editors.
- Uses a compact register-based data structure.
- Supports register merging and estimation.

### 4. Exact vs. Approximate Counting
Compares two distinct-counting approaches:

- **Exact Counting:** Tracks distinct editor identifiers.
- **HyperLogLog:** Estimates distinct contributors using probabilistic hashing.

The comparison evaluates:
- Estimated unique contributors.
- Absolute error.
- Relative error.
- Processing time.
- Memory consumption.

### 5. MongoDB Integration
Stores aggregated streaming results, including:
- Window start and end timestamps.
- Total edits.
- Exact unique editors.
- Estimated unique editors.
- HLL estimation error.
- Human edits.
- Bot edits.
- Unknown editor classifications.

### 6. Interactive Dashboard
The Streamlit dashboard provides:
- Real-time editing activity overview.
- Editing activity trends.
- Estimated unique editors.
- Edits vs. unique editors.
- Exact counting vs. HLL comparison.
- Bot vs. human editing activity.
- HyperLogLog configuration and statistics.
- Streaming window records.

---

## HyperLogLog Configuration

The current implementation uses:

| Parameter | Value |
|---|---:|
| Precision (p) | 12 |
| Number of Registers (m) | 4,096 |
| Register Memory | 4 KB |
| Hash Function | FNV-1a with avalanche mixing |

The estimated relative standard error of standard HyperLogLog is:

\[
RSE \approx \frac{1.04}{\sqrt{m}}
\]

For 4,096 registers:

\[
RSE \approx 1.625\%
\]

This theoretical value provides a reference for evaluating the actual estimation error.

---

## Project Structure

```text
WikipediaEditingMonitor/
│
├── src/
│   └── main/
│       └── scala/
│           └── ...
│
├── dashboard/
│   ├── app.py
│   └── requirements.txt
│
├── project/
│
├── build.sbt
├── .gitignore
└── README.md
```

*Note: The source directory may contain additional Scala packages and classes for the producer, streaming processor, HyperLogLog implementation, benchmarking, and MongoDB integration.*

---

## Prerequisites

Make sure the following software is installed:

- Java JDK 21
- Scala 2.13
- sbt
- Apache Kafka
- Apache Spark 4.2.0
- MongoDB
- Python 3.10 or later

---

## Setup and Execution

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/WikipediaEditingMonitor.git
cd WikipediaEditingMonitor
```

### 2. Start Apache Kafka

Start your Kafka broker and make sure it is available at:

```text
127.0.0.1:9092
```

Create the Kafka topic:

```bash
kafka-topics.bat --create \
  --topic wikipedia-raw-events \
  --bootstrap-server 127.0.0.1:9092 \
  --partitions 3 \
  --replication-factor 1
```

### 3. Start MongoDB

Make sure MongoDB is running locally:

```text
mongodb://127.0.0.1:27017
```

The application uses the `WikipediaMonitor` database to store aggregated statistics.

### 4. Run the Scala Application

Open the project in IntelliJ IDEA or use sbt:

```bash
sbt run
```

Run the Kafka producer and Spark streaming components according to their application entry points and execution configuration.

### 5. Run the Streamlit Dashboard

Navigate to the dashboard directory:

```bash
cd dashboard
```

Create and activate a Python virtual environment:

```bash
python -m venv venv
```

On Windows PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Run the dashboard:

```bash
streamlit run app.py
```

Open the local URL displayed by Streamlit, usually:

```text
http://localhost:8501
```

---

## Experimental Evaluation

The project evaluates HyperLogLog against exact distinct counting using:

- Estimation accuracy.
- Relative estimation error.
- Processing time.
- Memory requirements.

The evaluation uses controlled datasets with known numbers of distinct contributors, allowing the estimated results to be compared against exact ground truth.

Detailed experimental results, charts, and analysis will be presented in the project report.

---

## Project Objectives

1. Build a real-time data ingestion pipeline using Apache Kafka.
2. Process Wikipedia editing events using Spark Structured Streaming.
3. Implement HyperLogLog for approximate distinct counting.
4. Compare probabilistic estimation with exact counting.
5. Evaluate accuracy, processing performance, and memory usage.
6. Store streaming analytics in MongoDB.
7. Develop an interactive dashboard for monitoring editing activity.

---

## Limitations

- The analysis is restricted to English Wikipedia.
- HyperLogLog provides approximate counts rather than exact results.
- Results depend on the quality and availability of the live Wikimedia EventStreams connection.
- Local development configuration assumes Kafka and MongoDB are running on the same machine.

---

## Academic Context

**Course:** Big Data Analytics  
**Program:** M.Sc. in Artificial Intelligence  
**University:** An-Najah National University  
**Academic Year:** Winter 2026/2027

**Project Title:** Real-Time Wikipedia Editing Monitor: Streaming Analytics Using HyperLogLog

---

## License

This project was developed for academic and educational purposes.

A license can be added to define permissions for reuse and distribution.

---

## Acknowledgments

- Wikimedia Foundation for providing the Recent Changes EventStreams API.
- Apache Kafka and Apache Spark communities.
- The developers and researchers behind HyperLogLog and probabilistic data structures.

