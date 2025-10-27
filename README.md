# Daily Weather ETL with Apache Airflow

This project automates the process of **extracting**, **transforming**, and **loading (ETL)** daily weather data for major Saudi cities using **Apache Airflow**.  
The pipeline fetches weather forecasts from the [Open-Meteo API](https://open-meteo.com/), processes them with **pandas**, and stores the results in a **PostgreSQL** database.

---

## Project Overview

| Stage | Description |
|--------|--------------|
| **Extract** | Fetches JSON weather data (temperature, precipitation, windspeed, sunshine) for Riyadh, Jeddah, Dammam, and Al-Baha. |
| **Transform** | Converts and cleans JSON data into a structured DataFrame using pandas. |
| **Load** | Writes daily records into a PostgreSQL table named `weather_data`. |

---

## Tech Stack

- **Apache Airflow 2.9.3**
- **Python 3.10+**
- **pandas**, **requests**, **SQLAlchemy**
- **Docker + docker-compose** (for orchestration)
- **PostgreSQL** (as the target database)

---

## Repository Structure

```
airflow-docker/
│
├── dags/
│   └── daily_weather_dag.py        
│
├── plugins/                        
│
├── docker/
│   └── docker-compose.yaml         
│
├── config/                        
│
├── .env                            
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Setup & Usage

### 1️ Prerequisites
- **Docker** and **Docker Compose** installed  
- (Optional) a running PostgreSQL database container or service

### 2️ Environment Variables
Create a `.env` file in the project root (this file is ignored by Git):

```
WEATHER_DB_URI=postgresql+psycopg2://airflow:airflow@postgres/weatherdb
```

### 3️ Run Airflow
```
cd docker
docker compose up -d
```

Access the Airflow UI → [http://localhost:8080](http://localhost:8080)

Default credentials:
```
user: airflow
pass: airflow
```

---

## Notes
- The DAG runs every day at **6:00 AM** (cron: `0 6 * * *`)
- Modify the schedule or city list inside `daily_weather_dag.py` as needed
- Use environment variables or Airflow connections to protect credentials

---

## License
This project is provided for educational purposes and portfolio demonstration.
