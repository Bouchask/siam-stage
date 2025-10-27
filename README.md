# SIEM AI Dashboard

This project is a real-time SIEM (Security Information and Event Management) dashboard that analyzes Wazuh alerts using a Large Language Model (LLM) to classify them as "True Positive" or "False Positive".

## 🛡️ Features

-   **Real-time Alert Processing**: Ingests Wazuh alerts in real-time using Kafka.
-   **AI-Powered Analysis**: Uses a local LLM (via Ollama) to analyze and classify alerts.
-   **Modern Dashboard**: A sleek, modern, and responsive dashboard to visualize alerts and statistics.
-   **API Backend**: A FastAPI backend to serve the analyzed data to the frontend.
-   **Scalable Architecture**: A multi-threaded consumer to handle a high volume of alerts.

## 🚀 Architecture

The project is composed of several components that work together:

1.  **Wazuh**: The source of security alerts. The producer reads alerts from the Wazuh alerts log file.
2.  **Kafka**: A distributed streaming platform used as a message broker to decouple the producer and consumer.
3.  **Producer (`Producer.py`)**: Reads alerts from the Wazuh log file and sends them to a Kafka topic.
4.  **Consumer (`consumer_llm.py`)**: Consumes alerts from the Kafka topic, sends them to the LLM for analysis, and stores the results in a SQLite database.
5.  **LLM (Ollama)**: The AI model that classifies the alerts.
6.  **SQLite**: A lightweight database to store the analyzed alerts.
7.  **API (`api.py`)**: A FastAPI application that provides a REST API to access the analyzed alerts and statistics.
8.  **Frontend (`app.py` & `index.html`)**: A Flask application that serves a modern HTML/CSS/JS dashboard to visualize the data.

## ⚙️ Setup and Installation

1.  **Prerequisites**:
    *   Python 3.7+
    *   Kafka
    *   Ollama with a running model (e.g., `llama3:8b`)
    *   Wazuh (or at least the `alerts.json` file)

2.  **Clone the repository**:
    ```bash
    git clone <repository-url>
    cd <repository-directory>
    ```

3.  **Install the dependencies**:
    ```bash
    pip install -r requirements.txt
    ```

4.  **Configure the project**:
    *   Make sure your Kafka server is running on `localhost:9092`.
    *   Update the `file` path in `main.py` to point to your `alerts.json` file.
    *   Make sure your Ollama server is running and accessible.

## 🏃‍♂️ How to Run

1.  **Start the API**:
    ```bash
    python api.py
    ```
    This will start the FastAPI server on `http://127.0.0.1:8000`.

2.  **Start the Frontend**:
    ```bash
    python app.py
    ```
    This will start the Flask server on `http://127.0.0.1:5000`.

3.  **Start the Consumer**:
    ```bash
    python consumer_llm.py
    ```
    The consumer will ask for the Kafka topic name.

4.  **Start the Producer**:
    ```bash
    python main.py
    ```
    The producer will ask for the Kafka topic name. Use the same name as in the consumer.

5.  **Open the Dashboard**:
    Open your browser and navigate to `http://127.0.0.1:5000` to see the real-time alerts.

## 🎨 Dashboard

The dashboard provides the following information:

*   **Total Alerts**: The total number of alerts processed.
*   **True Positive**: The number of alerts classified as "True Positive".
*   **False Positive**: The number of alerts classified as "False Positive".
*   **Accuracy**: The ratio of "True Positive" alerts to the total number of alerts.
*   **Live Alert Stream**: A real-time table of the latest alerts with their classification and the LLM's reasoning.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a pull request or open an issue.
