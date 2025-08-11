# Airflow Data Pipeline Project

This project uses **Apache Airflow** running in Docker to automate the ingestion of datasets related to:
- **WHO breast cancer mortality rates**
- **Weather data**
- **Air pollution data**

It uploads datasets to AWS S3 and sends email notifications when workflows succeed or fail.

---

## Features
- **Automated ingestion** from APIs and local files
- **Upload to AWS S3**
- **Email notifications** on success/failure

---

## Project Structure
dags/ # Airflow DAGs for ingestion
data_files/ # Local CSV files for manual uploads
docker-compose.yaml # Docker setup for Airflow

---

## Requirements
- Docker & Docker Compose
- AWS S3 bucket
- `.env` file containing credentials:
```env
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
EMAIL_RECEIVER=youremail@example.com
