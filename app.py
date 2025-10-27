# --- Hada howa app.py (Flask Server) ---

from flask import Flask, render_template

# 1. N'sawnbo l'App dyal Flask
app = Flask(__name__)

# 2. L'route l'wa7ida dyalo
@app.route('/')
def dashboard():
    """
    Had l'route l'mohimma dyalha hiya t'servi l'file 'index.html'
    """
    return render_template('index.html')

# 3. L'Main bach n'khdmo l'server
if __name__ == "__main__":
    print("==========================================================")
    print(">>> 🛡️ Frontend Dashboard khdam 3la http://127.0.0.1:5000")
    print("==========================================================")
    # Kan khdmoh f port 5000 bach maytcharbch m3a l'API (li f 8000)
    app.run(debug=True, port=5000)