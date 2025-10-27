from Producer import Producer
from Topic import Topic


if __name__ == "__main__" :
    file = "/var/ossec/logs/alerts/alerts.json"
    name_topic = input(" donne une name pour topic :  ")
    topic = Topic(name_topic)
    topic.create_topic()
    producer = Producer(name_topic,file)
    producer.create_producer()
