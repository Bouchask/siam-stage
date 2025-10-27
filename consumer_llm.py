# --- Hada howa consumer_llm.py (Version 2.0 - Multi-Threaded) ---

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import json
import sys
import ollama
import sqlite3
import time
import threading # <-- 1. Zidna Threading
import queue     # <-- 2. Zidna Queues

# --- 0. CONSTANTS ---
NUM_LLM_WORKERS = 4  # Kheddem 4 d'3emmal f'd9a w7da (zido ila bghiti)
DB_PATH = 'alerts.db'

# --- 1. Database Setup (Nfsso) ---
def setup_database():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('''
    CREATE TABLE IF NOT EXISTS analyzed_alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp TEXT,
        wazuh_id TEXT UNIQUE,
        rule_id TEXT,
        description TEXT,
        full_log TEXT,
        classification TEXT,
        reason TEXT
    )
    ''')
    conn.commit()
    conn.close()
    print("[DB] Database 'alerts.db' waajda.")

# --- 2. L'Prompt Template (Nfsso) ---
LLM_PROMPT_TEMPLATE = """
You are a SOC analyst. Classify this Wazuh JSON alert as 'True Positive' or 'False Positive'.
Return ONLY a valid JSON object with "classification" and "reason" keys.

Alert:
{alert_json}

Response:
"""

# --- 3. Function dyal LLM (Nfsha) ---
def analyze_with_llm(alert_json):
    prompt = LLM_PROMPT_TEMPLATE.format(alert_json=json.dumps(alert_json, indent=2))
    try:
        response = ollama.chat(
            model='llama3:8b',
            messages=[{'role': 'user', 'content': prompt}],
            format='json'
        )
        llm_result = json.loads(response['message']['content'])
        return llm_result
    except Exception as e:
        print(f"  [LLM Error] Ma9drtch ndwi m3a Ollama: {e}")
        return None

# --- 4. L'3emmal dyalna (Workers) ---

def llm_worker(kafka_q, db_q, stop_event):
    """
    Hada 3emmal (Worker): kayhez men kafka_q, kay 3iyet l'LLM, 
    o kay 7et l'resulta f db_q.
    """
    print(f"[Worker-{threading.current_thread().name}] LLM Worker bda.")
    while not stop_event.is_set():
        try:
            # Tsennah l'alert f'listat l'khdma (max 1s)
            alert = kafka_q.get(timeout=1)
            
            wazuh_id = alert.get('id', str(time.time()))
            print(f"  [LLM Worker] Kay 7ellel Alert (ID: {wazuh_id}) ...")
            
            llm_analysis = analyze_with_llm(alert)
            
            # 7ett l'resulta f'listat l'ktaba
            db_q.put((alert, llm_analysis))
            
            kafka_q.task_done() # Salit l'khdma
            
        except queue.Empty:
            continue # Listat l'khdma khawya, b9a t'tsenna

def db_writer_worker(db_q, stop_event):
    """
    Hada l'katib (Secretary): kayhez men db_q o kay kteb f SQLite.
    (Wa7ed bohdo bach matblookach l'database)
    """
    print(f"[Worker-{threading.current_thread().name}] DB Writer bda.")
    
    # Kolly thread khasso connection dyalo
    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
    except sqlite3.Error as e:
        print(f"[DB Error] L'Katib ma9drch i t'connecta: {e}")
        return

    while not stop_event.is_set():
        try:
            alert, llm_analysis = db_q.get(timeout=1)
            
            if llm_analysis:
                # N'khzno f Database
                try:
                    cursor.execute(
                        "INSERT INTO analyzed_alerts (timestamp, wazuh_id, rule_id, description, full_log, classification, reason) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            alert.get('timestamp'),
                            alert.get('id', str(time.time())),
                            alert.get('rule', {}).get('id'),
                            alert.get('rule', {}).get('description'),
                            alert.get('full_log'),
                            llm_analysis.get('classification'),
                            llm_analysis.get('reason')
                        )
                    )
                    conn.commit()
                    print(f"    [DB Writer] Alert (ID: {alert.get('id')}) t'enregistra. ({llm_analysis.get('classification')})")
                
                except sqlite3.IntegrityError:
                    print(f"    [DB Error] Alert ID {alert.get('id')} deja kayn.")
                except sqlite3.Error as e:
                    print(f"    [DB Error] Ma9drtch n'kteb: {e}")
            else:
                 print(f"    [DB Writer] Tla'ghya l'analyse dyal Alert (ID: {alert.get('id')})")

            db_q.task_done()
            
        except queue.Empty:
            continue
    
    conn.close()
    print("[DB Writer] Connection closed.")


# --- 5. L'Main Class (Mbeddla) ---
class Consumer:
    def __init__(self, name_topic):
        self.name_topic = name_topic
        self.kafka_consumer = None
        self.kafka_queue = queue.Queue(maxsize=100) # Listat l'khdma (max 100 alert f'l'intidar)
        self.db_queue = queue.Queue(maxsize=100)    # Listat l'ktaba
        self.stop_event = threading.Event()         # Signal bach n'weqfo l'3emmal
        self.threads = []

    def start_consuming(self):
        # 1. Bda l'katib (DB Writer)
        db_thread = threading.Thread(target=db_writer_worker, args=(self.db_queue, self.stop_event), name="DB-Writer")
        db_thread.start()
        self.threads.append(db_thread)
        
        # 2. Bda l'3emmal (LLM Workers)
        for i in range(NUM_LLM_WORKERS):
            worker = threading.Thread(target=llm_worker, args=(self.kafka_queue, self.db_queue, self.stop_event), name=f"LLM-Worker-{i}")
            worker.start()
            self.threads.append(worker)

        # 3. T'connecta l'Kafka
        try:
            self.kafka_consumer = KafkaConsumer(
                self.name_topic,
                bootstrap_servers="localhost:9092",
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                auto_offset_reset='latest',
                group_id="llm_analyzer_group_fast" # Smiya jdida
            )
            print("[Kafka] Consumer m'connecte l topic:", self.name_topic)
            print(f"\n>>> {NUM_LLM_WORKERS} LLM workers kaytsennaw l'khdma...")
            
            # 4. Bda t'sennnet (Hada howa l'Boss)
            for msg in self.kafka_consumer:
                # L'Boss khdamto hiya i 7ett l'khdma f'lista
                self.kafka_queue.put(msg.value)

        except KafkaError as kf:
            print(f" kafka error  : {kf}")
        except KeyboardInterrupt:
            print("\nStop crlt + c .. Kaynheyi l'khdma...")
        except Exception as e:
            print(f"error : {e}")
        finally:
            # 5. Sift signal l'3emmal bach i weqfo
            self.stop_event.set()
            
            # 6. Tsennahom ikemlo l'khdma li f'yedhom
            print("Kaytsenna l'workers isaliw...")
            for t in self.threads:
                t.join()
                
            if self.kafka_consumer:
                self.kafka_consumer.close()
                print("[Kafka] Consumer closed.")
            print("Kolshi sala mzyan. Bye.")

# --- 6. L'Main ---
if __name__ == "__main__":
    setup_database() # 1. Kan 9ado l'database
    
    name_topic = input("Donne name de topic pls : ")
    consumer = Consumer(name_topic)
    consumer.start_consuming() # 2. Bda l'khdma