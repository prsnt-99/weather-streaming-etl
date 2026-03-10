# 🌦 Real-Time Weather Streaming ETL Pipeline on Google Cloud

## 📌 Project Overview

This project demonstrates how to build a **production-grade real-time streaming ETL pipeline** using **Google Cloud Platform (GCP)**. The system continuously generates simulated weather data, streams it through a messaging system, processes it in real time using Apache Beam, and stores it in a cloud data warehouse for analytics.

This architecture represents a **modern event-driven data engineering pipeline** commonly used for **real-time analytics, IoT data processing, and streaming applications**.

---

# 🏗 Architecture

```text
Cloud Run
(Weather Data Generator)
        │
        ▼
Pub/Sub Topic
(weather-topic)
        │
        ▼
Dataflow Streaming Pipeline
(Apache Beam Transformations)
        │
        ▼
BigQuery Data Warehouse
(weather_dataset.weather_data)
```

---

# 🚀 Technologies Used

| Technology            | Purpose                             |
| --------------------- | ----------------------------------- |
| Google Cloud Run      | Generates real-time weather data    |
| Google Cloud Pub/Sub  | Messaging and streaming ingestion   |
| Google Cloud Dataflow | Stream processing using Apache Beam |
| Apache Beam           | Data transformation framework       |
| Google BigQuery       | Data warehouse for analytics        |
| Google Cloud Storage  | Staging and temporary storage       |
| Docker                | Containerization for Cloud Run      |

---

# 📂 Project Structure

```text
weather-streaming-etl
│
├── producer_service
│   ├── main.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── dataflow_pipeline
│   └── weather_pipeline.py
│
└── README.md
```

---

# ⚙️ Step-by-Step Implementation

---

# 1️⃣ Create GCP Project

Create a project in **Google Cloud Console**.

```text
Project Name: weather-streaming-project
Project ID: bucket-to-bigquery-460508
```

Set the project in Cloud Shell:

```bash
gcloud config set project bucket-to-bigquery-460508
```

---

# 2️⃣ Enable Required APIs

```bash
gcloud services enable \
run.googleapis.com \
pubsub.googleapis.com \
dataflow.googleapis.com \
bigquery.googleapis.com \
storage.googleapis.com \
artifactregistry.googleapis.com \
cloudbuild.googleapis.com
```

---

# 3️⃣ Create Cloud Storage Bucket

Dataflow requires a bucket for staging pipeline files.

```bash
gsutil mb -l us-east1 gs://weather-etl-streaming-bucket
```

Create folders:

```bash
gsutil mkdir gs://weather-etl-streaming-bucket/temp
gsutil mkdir gs://weather-etl-streaming-bucket/staging
```

---

# 4️⃣ Create Pub/Sub Topic

```bash
gcloud pubsub topics create weather-topic
```

This topic will receive real-time weather events.

---

# 5️⃣ Create BigQuery Dataset

Open **BigQuery Console** and create:

```text
Dataset Name: weather_dataset
Location: US
```

The table will be automatically created by Dataflow.

---

# 6️⃣ Build Weather Producer Service

Create folder:

```bash
mkdir producer_service
cd producer_service
```

---

## producer_service/main.py

```python
import time
import random
import threading
from datetime import datetime
from flask import Flask
from google.cloud import pubsub_v1

app = Flask(__name__)

project_id="bucket-to-bigquery-460508"
topic_id="weather-topic"

publisher=pubsub_v1.PublisherClient()
topic_path=publisher.topic_path(project_id,topic_id)

cities=["Delhi","London","Tokyo","New York","Paris"]
weather_types=["Sunny","Cloudy","Rainy","Storm"]

def generate_weather():

    city=random.choice(cities)
    temperature=random.randint(10,40)
    humidity=random.randint(20,90)
    wind=random.randint(1,20)
    weather=random.choice(weather_types)

    timestamp=datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    return f"{city},{temperature},{humidity},{wind},{weather},{timestamp}"

def publish_weather():

    while True:

        event=generate_weather()

        publisher.publish(topic_path,event.encode("utf-8"))

        print("Published:",event)

        time.sleep(3)

@app.route("/")
def home():
    return "Weather Producer Running"

if __name__=="__main__":

    thread=threading.Thread(target=publish_weather)
    thread.start()

    app.run(host="0.0.0.0",port=8080)
```

---

## requirements.txt

```text
flask
google-cloud-pubsub
```

---

## Dockerfile

```dockerfile
FROM python:3.10

WORKDIR /app

COPY requirements.txt .

RUN pip install -r requirements.txt

COPY main.py .

CMD ["python","main.py"]
```

---

# 7️⃣ Build Docker Image

```bash
gcloud builds submit --tag gcr.io/bucket-to-bigquery-460508/weather-producer
```

---

# 8️⃣ Deploy to Cloud Run

```bash
gcloud run deploy weather-producer \
--image gcr.io/bucket-to-bigquery-460508/weather-producer \
--platform managed \
--region us-east1 \
--allow-unauthenticated
```

After deployment, the service will start generating weather events.

---

# 9️⃣ Create Streaming ETL Pipeline

Create folder:

```bash
mkdir dataflow_pipeline
cd dataflow_pipeline
```

---

## dataflow_pipeline/weather_pipeline.py

```python
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions,StandardOptions

PROJECT="bucket-to-bigquery-460508"

INPUT_TOPIC=f"projects/{PROJECT}/topics/weather-topic"

OUTPUT_TABLE=f"{PROJECT}:weather_dataset.weather_data"

def parse_weather(row):

    fields=row.split(",")

    return{

        "city":fields[0],
        "temperature":int(fields[1]),
        "humidity":int(fields[2]),
        "wind_speed":int(fields[3]),
        "weather":fields[4],
        "timestamp":fields[5]

    }

pipeline_options=PipelineOptions(

    runner="DataflowRunner",
    project=PROJECT,
    region="us-east1",
    temp_location="gs://weather-etl-streaming-bucket/temp",
    staging_location="gs://weather-etl-streaming-bucket/staging"

)

pipeline_options.view_as(StandardOptions).streaming=True

with beam.Pipeline(options=pipeline_options) as pipeline:

    weather_data=(

        pipeline

        | "ReadFromPubSub"
        >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)

        | "DecodeMessage"
        >> beam.Map(lambda x:x.decode("utf-8"))

        | "ParseWeatherData"
        >> beam.Map(parse_weather)

    )

    schema="city:STRING,temperature:INTEGER,humidity:INTEGER,wind_speed:INTEGER,weather:STRING,timestamp:STRING"

    (

        weather_data

        | "WriteToBigQuery"

        >> beam.io.WriteToBigQuery(

            OUTPUT_TABLE,
            schema=schema,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND

        )

    )
```

---

# 🔟 Install Apache Beam

```bash
pip install "apache-beam[gcp]==2.54.0"
```

---

# 1️⃣1️⃣ Run Dataflow Streaming Job

```bash
python weather_pipeline.py \
--runner DataflowRunner \
--project bucket-to-bigquery-460508 \
--region us-east1 \
--temp_location gs://weather-etl-streaming-bucket/temp \
--staging_location gs://weather-etl-streaming-bucket/staging
```

This will start a **Dataflow streaming job**.

---

# 📊 Verify Pipeline

## Dataflow Job

```text
Console → Dataflow → Jobs
```

Status should be:

```text
Running
Streaming
```

---

## Pub/Sub Messages

```text
Pub/Sub → weather-topic
```

Messages should appear every few seconds.

---

## BigQuery Data

```sql
SELECT *
FROM weather_dataset.weather_data
ORDER BY timestamp DESC
LIMIT 10;
```

---

# 🔄 ETL Workflow Explanation

### Extract

Weather data is generated by **Cloud Run** and published to Pub/Sub.

### Transform

Apache Beam transforms the streaming messages into structured records.

### Load

Processed data is stored in **BigQuery** for analytics.

---

# 📈 Possible Enhancements

### Window Aggregations

Calculate average temperature every 5 minutes.

### Dead Letter Queue

Handle malformed messages.

### Real-Time Dashboard

Visualize data using Looker Studio.

### Monitoring

Use Cloud Monitoring for alerts and metrics.

---

# 🎯 Learning Outcomes

This project demonstrates:

* Real-time streaming ETL architecture
* Event-driven data pipelines
* Serverless data engineering on GCP
* Apache Beam stream processing
* BigQuery real-time analytics

---

# 📜 License

This project is for educational and demonstration purposes.
