from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import time
class Producer:
    def __init__(self , name_topic , file):
        self.name_topic = name_topic
        self.file = file
    def create_producer(self):
        producer = None
        try:
            producer = KafkaProducer(bootstrap_servers = "localhost:9092" , value_serializer = lambda v : json.dumps(v).encode('utf-8'))
            with open(self.file , "r") as f:
                f.seek(0,2)
                while True : 
                    line =  f.readline()
                    if not line :
                        time.sleep(0.1)
                        continue
                    line = line.strip()
                    try :
                            line = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    producer.send(self.name_topic , value = line)
                    print(f" producer send  message : {line}")
        except KafkaError as kf :
            print(f"error kafka : {kf}")
        except FileNotFoundError : 
            print("FileNotFoundError")
        except KeyboardInterrupt:
            print("\nArrêt b CTRL+C...")
        except Exception as e :
            print(f" error  : {e}")
        finally :
            if producer: # <--- ZID HAD L CHECK
                producer.close()