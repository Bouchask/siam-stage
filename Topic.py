from kafka.admin import KafkaAdminClient,NewTopic
from kafka.errors import TopicAlreadyExistsError
class Topic :
    def __init__(self,topic_name):
        self.name_Topic = topic_name
    def create_topic(self):
        admin_client = None
        try:
            admin_client = KafkaAdminClient(bootstrap_servers = "localhost:9092" , client_id = "admin_1")
            topic_list = []
            topic_list.append(NewTopic(name = self.name_Topic , num_partitions = 1 , replication_factor = 1))
            admin_client.create_topics(topic_list , validate_only=False)
            print(f"topic {self.name_Topic} create avec succes  ")
        except TopicAlreadyExistsError :
            print("topic deja create")
        except Exception as e :
            print(f"error  :  {e}")
        finally:
            if admin_client :
                admin_client.close()
                