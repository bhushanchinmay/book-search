# Book Search

A Spring Boot REST API for full-text search over a catalogue of books stored in PostgreSQL.

## Features

- Full-text search over title, description and ISBN, ranked by relevance
- Free-text queries, including quoted phrases and excluded words
- Result limit with input validation and `400 Bad Request` errors
- CSV importer that is safe to re-run
- Health check through Spring Boot Actuator
- Tests that run against a throwaway PostgreSQL through Testcontainers

## Running the application

### Prerequisites

- Java 21+
- Maven
- Docker Desktop

### Configuration

Settings are read from environment variables, kept in a `.env` file that is not committed. Create it from the example before the first run:

```bash
cp .env.example .env
```

| Variable | Used by |
|----------|---------|
| `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Docker Compose, the importer and the application |
| `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` | Docker Compose (pgAdmin) |
| `SERVER_PORT` | The application (`run.sh` checks port 8080) |

The application defaults to database `library` and user `admin`. It has no default password, so `POSTGRES_PASSWORD` must be set.

### Quick start

```bash
./run.sh
```

The script:

1. Checks that Docker is running.
2. Checks port 8080 and, if it is in use, asks before stopping the process.
3. Starts the containers and waits for PostgreSQL to accept connections.
4. Runs the importer. A failed import prints a warning and startup continues.
5. Starts the application.

### Manual steps

Run these from the project root after creating `.env`.

1. Load the environment variables:
   ```bash
   set -a
   source .env
   set +a
   ```
2. Start the containers: `docker compose up -d`
3. Import the data: `mvn clean compile exec:java -Dexec.mainClass="com.h2.DBImporter"`
4. Run the application: `mvn spring-boot:run`

## API

### Search

`GET http://localhost:8080/books/search?searchTerm=algorithms`

| Parameter | Required | Description |
|-----------|----------|-------------|
| `searchTerm` | Yes | Free text, for example `data structures`, `"exact phrase"` or `-excluded`. Must not be blank. |
| `limit` | No | Whole number from 1 to 100. Default 20. |

Results are ordered by relevance, with title matches weighted above description matches. A blank `searchTerm` or an invalid `limit` returns `400 Bad Request`.

### Other endpoints

- Health check: http://localhost:8080/actuator/health returns `{"status":"UP"}` when the application and database are up.
- pgAdmin: http://localhost:5050, with the login set in `.env`.

## Project structure

```
book-search/
├── db/
│   └── create_schema.sql    # Tables, indexes and the search trigger
├── src/main/java/com/h2/
│   ├── App.java             # Application entry point
│   ├── DBImporter.java      # Loads the books CSV into the database
│   ├── controller/          # HTTP endpoints and error responses
│   ├── service/             # Input validation and search logic
│   ├── repository/          # Database queries
│   └── entity/              # JPA entities
├── src/test/                # Tests and sample data
├── docker-compose.yml       # PostgreSQL and pgAdmin
└── run.sh                   # Local startup script
```

## Data flow

```mermaid
sequenceDiagram
    participant User
    participant Script as ./run.sh
    participant Importer as DBImporter.java
    participant DB as PostgreSQL
    participant App as Spring Boot

    User->>Script: Run Application
    Script->>DB: Start Container
    Script->>Importer: Run Import
    Importer->>DB: Insert Books (Batch)
    DB->>DB: Trigger: Update search_vector
    Script->>App: Start Server
    User->>App: GET /books/search?searchTerm=java
    App->>DB: SELECT ... @@ websearch_to_tsquery('english', 'java') ORDER BY ts_rank
    DB-->>App: Return Results (Sorted by Rank)
    App-->>User: JSON Response
```

## Design decisions

**PostgreSQL for data and search.** PostgreSQL 17 is both the system of record and the search engine. This avoids running a separate search service and keeping its index in sync. No latency figure has been measured, and latency depends on the data, query, hardware and load.

**Java importer instead of `COPY`.** The dataset has dirty rows, and the links between books and authors have to be built during the load. `DBImporter` skips rows with an invalid book ID, inserts in batches of 1000 and uses `ON CONFLICT DO NOTHING`, so it can be re-run after a partial failure.

**Trigger-maintained search vector.** The `books_search_vector_update` trigger fills the `tsvector` column `search_vector` on every insert and update. A GIN index covers the column. `BookRepository` queries it with `websearch_to_tsquery` and ranks results with `ts_rank`.

**Precise types and NULL for missing values.** The schema uses `BIGINT`, `INTEGER`, `NUMERIC` and `DATE` for IDs, counts, decimals and dates. Missing or unparseable numbers and dates are stored as `NULL`, never `0`.

## Testing

```bash
mvn test
```

Docker must be running. [Testcontainers](https://testcontainers.com/) starts a PostgreSQL 17 container with the schema and a few sample books, so no database setup or import is needed. The [CI workflow](.github/workflows/ci.yml) runs `mvn -B verify` on every pull request and on pushes to `main`.

## Troubleshooting

| Problem | Fix |
|---------|-----|
| Port 8080 is already in use | Find the process with `lsof -i :8080` and stop it with `kill <PID>`. |
| Connection refused | Check that Docker is running and the database container is up with `docker ps`. |
| Database not ready or startup errors | Read the logs with `docker compose logs -f db`. |
| Stale build output | Run `mvn clean install`. |
