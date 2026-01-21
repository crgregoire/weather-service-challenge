# Weather API

A Go-based weather service that provides current and weekly forecasts for US locations using the National Weather Service API.

## Getting Started

### Prerequisites
- Go 1.24.2 or later

### Setup
1. Clone the repository and navigate to the project directory
2. Install dependencies:
   ```bash
   go mod download
   ```
3. Run the server:
   ```bash
   go run main.go
   ```

The server starts on `http://localhost:8080`
Eventually dynamic ports will be added

## Testing the API

### Run Tests
```bash
go test -v
```

### Run Concurrency / Leak Checks

**Race detector (data races):**

```bash
go test -race -v ./...
```

**Goroutine/channel leak tests:**

```bash
go test -v ./helpers -run "Test.*Leak"
```

### Manual Testing with curl

**Current weather forecast:**
```bash
curl "http://localhost:8080/weather?lat=40.7128&lon=-74.0060"
```

**Weekly forecast:**
```bash
curl "http://localhost:8080/weather/forecast?lat=40.7128&lon=-74.0060"
```

**Health check:**
```bash
curl "http://localhost:8080/health"
```

**Batch forecast (concurrently processed using a worker pool / fan-out fan-in):**

```bash
curl -X POST "http://localhost:8080/weather/batch" \
  -H "Content-Type: application/json" \
  -d '{
    "locations": [
      { "lat": 40.7128, "lon": -74.0060 },
      { "lat": 34.0522, "lon": -118.2437 },
      { "lat": 41.8781, "lon": -87.6298 }
    ]
  }'
```

### Example Responses

**Current Weather:**
```json
{
  "shortForecast": "Sunny",
  "temperature": 72,
  "temperatureUnit": "F",
  "temperatureType": "moderate",
  "location": "New York, NY, United States"
}
```

**Weekly Forecast:**
```json
{
  "location": "New York, NY, United States",
  "periods": [
    {
      "number": 1,
      "name": "Today",
      "temperature": 72,
      "temperatureUnit": "F",
      "temperatureType": "moderate",
      "shortForecast": "Sunny",
      "windSpeed": "10 mph",
      "probabilityOfPrecipitation": 0
    }
  ]
}
```

## API Endpoints

- `GET /weather?lat={latitude}&lon={longitude}` - Current weather forecast
- `GET /weather/forecast?lat={latitude}&lon={longitude}` - Weekly weather forecast
- `POST /weather/batch` - Batch current forecasts (processes multiple coordinates concurrently)
- `GET /health` - Health check endpoint

## Concurrency & Performance Features

- **Concurrent API calls**: for a single request, we fetch grid points + location name concurrently.
- **Context + timeouts**: all external calls use `context.Context` and timeouts to avoid runaway work.
- **Rate limiting**: a semaphore-style limiter caps concurrent upstream API calls (protects NWS / Nominatim).
- **Caching (thread-safe)**: in-memory cache (via `sync.Map`) with TTL reduces repeated upstream calls.
- **Worker pool / fan-out fan-in**: the batch endpoint distributes locations across a fixed worker pool and fans results back in.
- **Leak prevention**: cancellation paths avoid goroutine/channel leaks; we also include tests to validate this.

## Profiling with pprof

When you run `go run main.go`, pprof is served on **`http://localhost:6060`**.

**Goroutine count (readable):**

```bash
curl -s "http://localhost:6060/debug/pprof/goroutine?debug=1" | grep -c '^goroutine'
```

**Heap profile (interactive):**

```bash
go tool pprof "http://localhost:6060/debug/pprof/heap"
```

**Heap profile (web UI):**

```bash
go tool pprof -http=:8081 "http://localhost:6060/debug/pprof/heap"
```

## Geographic Restrictions
- **US Only**: The API only works for coordinates within the United States (including Hawaii and Alaska)
- **Coordinate Validation**: Uses a state boundary dataset to validate US coordinates
- **Non-US Locations**: Will return an error