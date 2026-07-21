# kafka-clickhouse-csv-pipeline
# CSV Processing Pipeline

## Overview

The **CSV Processing Pipeline** is a scalable backend application that processes large CSV files using an event-driven architecture. The application accepts CSV uploads through a REST API, parses the file, streams records to **Apache Kafka**, and stores the processed data in **ClickHouse** for fast analytical queries.

This project demonstrates asynchronous data processing, message queuing, and high-performance database integration for handling large datasets efficiently.

---

## Features

* Upload CSV files through a REST API
* Parse CSV files using PapaParse
* Publish CSV records to Apache Kafka
* Consume Kafka messages asynchronously
* Store processed data in ClickHouse
* Batch processing for improved performance
* Job status tracking
* Error handling and validation
* RESTful API architecture

---

## Tech Stack

### Backend

* Node.js
* Express.js

### Messaging

* Apache Kafka

### Database

* ClickHouse

### Libraries

* Multer
* PapaParse
* KafkaJS
* ClickHouse Client
* CORS

### Tools

* Docker
* Docker Compose
* VS Code

---

## System Architecture

```text
                +----------------+
                |    CSV File    |
                +-------+--------+
                        |
                        v
                +----------------+
                |  Express API   |
                +-------+--------+
                        |
                        v
                +----------------+
                |   PapaParse    |
                +-------+--------+
                        |
                        v
                +----------------+
                | Apache Kafka   |
                +-------+--------+
                        |
                        v
                +----------------+
                | Kafka Consumer |
                +-------+--------+
                        |
                        v
                +----------------+
                |  ClickHouse    |
                +----------------+
```

---

## Project Structure

```text
csv-processing-pipeline/
│
├── server.js
├── consumer.js
├── package.json
├── docker-compose.yml
├── .env
├── README.md
└── uploads/
```

---

## Installation

### Clone the Repository

```bash
git clone https://github.com/kishore04444/csv-processing-pipeline.git
cd csv-processing-pipeline
```

### Install Dependencies

```bash
npm install
```

---

## Running Kafka and ClickHouse

Start Docker services:

```bash
docker compose up -d
```

---

## Start the Application

Run the backend server:

```bash
node server.js
```

Run the Kafka consumer:

```bash
node consumer.js
```

---

## API Endpoint

### Upload CSV

```http
POST /upload
```

### Request

* Content-Type: multipart/form-data

Parameter:

| Field | Type     |
| ----- | -------- |
| file  | CSV File |

---

## Processing Flow

1. User uploads a CSV file.
2. Express receives the request.
3. Multer stores the uploaded file in memory.
4. PapaParse parses the CSV data.
5. Each row is published to Apache Kafka.
6. Kafka Consumer reads incoming messages.
7. Processed records are inserted into ClickHouse.
8. Job status is updated and returned to the client.

---

## Technologies Used

* Node.js
* Express.js
* Apache Kafka
* ClickHouse
* Docker
* PapaParse
* KafkaJS
* Multer
* JavaScript

---

## Key Learning Outcomes

* Event-driven architecture
* Message queue implementation
* REST API development
* Large CSV processing
* Asynchronous programming
* High-performance database integration
* Docker containerization
* Backend system design

---

## Future Improvements

* Authentication and authorization
* Progress tracking with WebSockets
* CSV validation rules
* Retry mechanism for failed messages
* Dead Letter Queue (DLQ)
* Bulk insert optimization
* Dashboard for upload history
* Support for multiple file formats

---

## Author

**Kishore R**

* GitHub: https://github.com/kishore04444
* LinkedIn: https://linkedin.com/in/kishore-r-618499283

---

## License

This project is developed for educational and learning purposes.
