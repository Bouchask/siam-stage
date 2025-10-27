# --- Hada howa api.py ---

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware # Bach l'frontend idwi m3ah
import sqlite3

# 1. Kan 9ado l'Database
DB_PATH = 'alerts.db'

def setup_database():
    """
    Kay 9ad database (SQLite file) o table ila makantch
    """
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

# 2. Function bach trje3 l'data bhal JSON
def dict_factory(cursor, row):
    d = {}
    for idx, col in enumerate(cursor.description):
        d[col[0]] = row[idx]
    return d

# 3. N'sawnbo l'App dyal FastAPI
app = FastAPI()

# 4. Kan sm7o l'frontend (CORS)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], # Kay9bel ay frontend (bdelha b http://localhost:3000 melli t9ad frontend)
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 5. Hada howa l'API Endpoint dyalk
@app.get("/api/alerts")
def get_alerts(limit: int = 100):
    """
    Kay jib aakher 100 alert t'analyse men database
    """
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = dict_factory # Bach irje3 JSON m9ad
        cursor = conn.cursor()
        
        cursor.execute("SELECT * FROM analyzed_alerts ORDER BY id DESC LIMIT ?", (limit,))
        alerts = cursor.fetchall()
        
        return alerts
        
    except sqlite3.Error as e:
        return {"error": str(e)}
    finally:
        if conn:
            conn.close()

# 6. Endpoint Jdid dyal STATS
@app.get("/api/stats")
def get_stats():
    """
    Kay jib stats 3la l'alerts: total, classification, o top 5 rules
    """
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = dict_factory # Bach irje3 JSON m9ad
        cursor = conn.cursor()
        
        # Total Alerts
        cursor.execute("SELECT COUNT(*) as total_alerts FROM analyzed_alerts")
        total_alerts = cursor.fetchone()['total_alerts']
        
        # Classification
        cursor.execute("SELECT classification, COUNT(*) as count FROM analyzed_alerts GROUP BY classification")
        classification_counts = {row['classification']: row['count'] for row in cursor.fetchall()}
        
        # Top 5 Rules
        cursor.execute("SELECT rule_id, COUNT(*) as count FROM analyzed_alerts WHERE rule_id IS NOT NULL GROUP BY rule_id ORDER BY count DESC LIMIT 5")
        top_rules = cursor.fetchall()
        
        return {
            "total_alerts": total_alerts,
            "classification_counts": classification_counts,
            "top_rules": top_rules
        }
        
    except sqlite3.Error as e:
        return {"error": str(e)}
    finally:
        if conn:
            conn.close()


# 7. L'Main bach n'khdmo l'server
if __name__ == "__main__":
    setup_database() # Kan t'akdo l'database kayna
    print(">>> Khedam FastAPI server 3la http://127.0.0.1:8000")
    uvicorn.run(app, host="127.0.0.1", port=8000)