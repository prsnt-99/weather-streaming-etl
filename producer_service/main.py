import time
import random
import threading
from datetime import datetime
from flask import Flask
from google.cloud import pubsub_v1

app = Flask(__name__)

project_id = "bucket-to-bigquery-460508"
topic_id = "weather-topic"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

cities = ["Delhi", "London", "Tokyo", "New York", "Paris"]
weather_types = ["Sunny", "Cloudy", "Rainy", "Storm"]


def generate_weather():

    city = random.choice(cities)
    temperature = random.randint(10, 40)
    humidity = random.randint(20, 90)
    wind = random.randint(1, 20)
    weather = random.choice(weather_types)

    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    return f"{city},{temperature},{humidity},{wind},{weather},{timestamp}"


def publish_weather():

    while True:
        event = generate_weather()
        publisher.publish(topic_path, event.encode("utf-8"))
        print("Published:", event)
        time.sleep(3)


@app.route("/")
def home():
    return "Weather producer running"


if __name__ == "__main__":

    thread = threading.Thread(target=publish_weather)
    thread.start()

    app.run(host="0.0.0.0", port=8080)