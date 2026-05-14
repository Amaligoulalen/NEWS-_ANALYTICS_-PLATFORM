# News Analytics Big Data Platform

A production-grade, end-to-end big data pipeline that scrapes real-time news articles, processes them through a medallion architecture (Bronze, Silver, Gold), and delivers analytics dashboards using modern data engineering tools.

## Features

- **Real news scraping** from Hespress, BBC, Reuters, and Al Jazeera using BeautifulSoup.
- **Data Lake** with MinIO (S3-compatible) organized into Bronze, Silver, and Gold layers.
- **Batch processing** orchestrated by Apache Airflow (DAGs for ingestion, cleaning, and analytics).
- **Stream processing** with Apache Kafka (producer and consumer containers for real-time ingestion).
- **Data quality enforcement** (missing fields, duplicates, short content) with rejection logging.
- **Analytics warehouse** in PostgreSQL, including tables for articles, trends, source stats, keywords, and rejected records.
- **Monitoring and visualization** with Grafana (five pre-built dashboards) and Prometheus for system metrics.
- **Fully containerized** with Docker Compose – single-command startup.

## Architecture
Scrapers --> MinIO (Bronze) --> Silver processing (deduplication, cleaning, validation)
|
v
Gold analytics (KPIs, aggregations)
|
v
PostgreSQL (warehouse) <-- Kafka streaming pipeline (real-time)
|
v
Grafana dashboards
^
|
Prometheus monitoring
