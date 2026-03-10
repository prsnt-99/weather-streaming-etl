import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

PROJECT = "bucket-to-bigquery-460508"

INPUT_TOPIC = f"projects/{PROJECT}/topics/weather-topic"

TABLE = f"{PROJECT}:weather_dataset.weather_data"


def parse_weather(row):

    fields = row.split(",")

    return {
        "city": fields[0],
        "temperature": int(fields[1]),
        "humidity": int(fields[2]),
        "wind_speed": int(fields[3]),
        "weather": fields[4],
        "timestamp": fields[5]
    }


pipeline_options = PipelineOptions(
    runner="DataflowRunner",
    project=PROJECT,
    region="us-east1",
    temp_location="gs://weather-etl-streaming-bucket/temp",
    staging_location="gs://weather-etl-streaming-bucket/staging"
)

pipeline_options.view_as(StandardOptions).streaming = True


with beam.Pipeline(options=pipeline_options) as p:

    data = (

        p
        | "Read PubSub"
        >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)

        | "Decode"
        >> beam.Map(lambda x: x.decode("utf-8"))

        | "Parse"
        >> beam.Map(parse_weather)

    )


    schema = (
        "city:STRING,"
        "temperature:INTEGER,"
        "humidity:INTEGER,"
        "wind_speed:INTEGER,"
        "weather:STRING,"
        "timestamp:STRING"
    )


    (

        data

        | "Write BigQuery"

        >> beam.io.WriteToBigQuery(
            TABLE,
            schema=schema,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
        )

    )