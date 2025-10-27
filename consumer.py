from kafka import KafkaConsumer
from kafka.errors import KafkaError
import time
import json
import sys
class Consumer :
    def __init__(self,name_topic):
        self.name_topic = name_topic
    
    def create_consumer(self):
        consumer = None
        try:
            consumer = KafkaConsumer(self.name_topic ,bootstrap_servers = "localhost:9092",value_deserializer = lambda v: json.loads(v.decode('utf-8')),auto_offset_reset = 'latest' , group_id = "1")
            for msg in consumer : 
                print(f"message de topic {msg.topic} : {json.dumps(msg.value,indent=2)}")
        except KafkaError as kf  :
            print(f" kafka error  : {kf}")
        except KeyboardInterrupt :
            print("stop crlt + c ..")
        except Exception as e :
            print(f"error : {e}")
        finally : 
            if consumer :
                consumer.close()

if __name__ == "__main__" :
    name_topic = input(" donne name de topic pls : ")
    consumer = Consumer(name_topic)
    consumer.create_consumer()