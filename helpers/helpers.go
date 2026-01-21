package helpers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// WeatherResponse represents the response from the National Weather Service API
type WeatherResponse struct {
	Properties struct {
		Periods []WeatherPeriod `json:"periods"`
	} `json:"properties"`
}

// WeatherPeriod represents a single weather period from the API response
type WeatherPeriod struct {
	Number                     int    `json:"number"`
	Name                       string `json:"name"`
	StartTime                  string `json:"startTime"`
	EndTime                    string `json:"endTime"`
	IsDaytime                  bool   `json:"isDaytime"`
	Temperature                int    `json:"temperature"`
	TemperatureUnit            string `json:"temperatureUnit"`
	TemperatureTrend           string `json:"temperatureTrend"`
	ProbabilityOfPrecipitation struct {
		UnitCode string `json:"unitCode"`
		Value    int    `json:"value"`
	} `json:"probabilityOfPrecipitation"`
	WindSpeed        string `json:"windSpeed"`
	WindDirection    string `json:"windDirection"`
	Icon             string `json:"icon"`
	ShortForecast    string `json:"shortForecast"`
	DetailedForecast string `json:"detailedForecast"`
}

// WeatherForecast represents our API response
type WeatherForecast struct {
	ShortForecast   string `json:"shortForecast"`
	Temperature     int    `json:"temperature"`
	TemperatureUnit string `json:"temperatureUnit"`
	TemperatureType string `json:"temperatureType"`
	Location        string `json:"location"`
}

// ForecastPeriod represents a single forecast period with enhanced data
type ForecastPeriod struct {
	Number                     int    `json:"number"`
	Name                       string `json:"name"`
	StartTime                  string `json:"startTime"`
	EndTime                    string `json:"endTime"`
	IsDaytime                  bool   `json:"isDaytime"`
	Temperature                int    `json:"temperature"`
	TemperatureUnit            string `json:"temperatureUnit"`
	TemperatureTrend           string `json:"temperatureTrend"`
	ProbabilityOfPrecipitation int    `json:"probabilityOfPrecipitation"`
	WindSpeed                  string `json:"windSpeed"`
	WindDirection              string `json:"windDirection"`
	Icon                       string `json:"icon"`
	ShortForecast              string `json:"shortForecast"`
	DetailedForecast           string `json:"detailedForecast"`
	TemperatureType            string `json:"temperatureType"`
}

// FullForecast represents the complete forecast response with location
type FullForecast struct {
	Location string           `json:"location"`
	Periods  []ForecastPeriod `json:"periods"`
}

// LocationInfo represents location data from geocoding
type LocationInfo struct {
	DisplayName string `json:"display_name"`
	Address     struct {
		Country string `json:"country"`
		State   string `json:"state"`
		City    string `json:"city"`
	} `json:"address"`
}

// StateBoundary represents the boundary of a US state, this is used to validate coordinates
type StateBoundary struct {
	Name   string  `json:"name"`
	MinLat float64 `json:"min_lat"`
	MaxLat float64 `json:"max_lat"`
	MinLng float64 `json:"min_lng"`
	MaxLng float64 `json:"max_lng"`
}

// StateBoundaries represents the complete state boundaries data
type StateBoundaries map[string]StateBoundary

// CacheEntry represents a cached weather forecast with expiration
type CacheEntry struct {
	Forecast     interface{}
	ExpiresAt    time.Time
	FullForecast bool
}

// WeatherCache provides thread-safe caching for weather forecasts
type WeatherCache struct {
	cache sync.Map // map[string]*CacheEntry where key is "lat,lon"
	ttl   time.Duration
}

// NewWeatherCache creates a new weather cache with specified TTL
func NewWeatherCache(ttl time.Duration) *WeatherCache {
	return &WeatherCache{ttl: ttl}
}

// Get retrieves a cached forecast if it exists and hasn't expired
func (wc *WeatherCache) Get(key string, fullForecast bool) (interface{}, bool) {
	entry, ok := wc.cache.Load(key)
	if !ok {
		return nil, false
	}

	cacheEntry := entry.(*CacheEntry)

	// Check if it's the right type
	if cacheEntry.FullForecast != fullForecast {
		return nil, false
	}

	// Check expiration
	if time.Now().After(cacheEntry.ExpiresAt) {
		wc.cache.Delete(key)
		return nil, false
	}

	return cacheEntry.Forecast, true
}

// Set stores a forecast in the cache
func (wc *WeatherCache) Set(key string, forecast interface{}, fullForecast bool) {
	wc.cache.Store(key, &CacheEntry{
		Forecast:     forecast,
		ExpiresAt:    time.Now().Add(wc.ttl),
		FullForecast: fullForecast,
	})
}

// Clear removes all expired entries (can be called periodically)
func (wc *WeatherCache) Clear() {
	now := time.Now()
	wc.cache.Range(func(key, value interface{}) bool {
		entry := value.(*CacheEntry)
		if now.After(entry.ExpiresAt) {
			wc.cache.Delete(key)
		}
		return true
	})
}

// RateLimiter limits concurrent operations using a semaphore pattern
type RateLimiter struct {
	semaphore     chan struct{}
	maxConcurrent int
}

// NewRateLimiter creates a new rate limiter with max concurrent operations
func NewRateLimiter(maxConcurrent int) *RateLimiter {
	return &RateLimiter{
		semaphore:     make(chan struct{}, maxConcurrent),
		maxConcurrent: maxConcurrent,
	}
}

// Acquire acquires a permit (blocks if at limit)
func (rl *RateLimiter) Acquire(ctx context.Context) error {
	select {
	case rl.semaphore <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release releases a permit
func (rl *RateLimiter) Release() {
	select {
	case <-rl.semaphore:
	default:
	}
}

// LocationRequest represents a request for weather at a location
type LocationRequest struct {
	Lat float64
	Lon float64
}

// BatchForecastResult holds the result of a batch forecast request
type BatchForecastResult struct {
	Lat      float64
	Lon      float64
	Forecast *WeatherForecast
	Error    error
}

// Global cache and rate limiter instances
var (
	weatherCache   = NewWeatherCache(5 * time.Minute) // 5 minute cache
	apiRateLimiter = NewRateLimiter(10)               // Max 10 concurrent API calls
)

// GetBatchWeatherForecasts processes multiple location requests concurrently using fan-out/fan-in pattern
// This demonstrates advanced concurrency: fan-out (distribute work) and fan-in (collect results)
func GetBatchWeatherForecasts(ctx context.Context, locations []LocationRequest) []BatchForecastResult {
	if len(locations) == 0 {
		return []BatchForecastResult{}
	}

	// Fan-out: Create a channel for requests
	requestChan := make(chan LocationRequest, len(locations))
	resultChan := make(chan BatchForecastResult, len(locations))

	// Send all requests to the channel
	for _, loc := range locations {
		requestChan <- loc
	}
	close(requestChan)

	// Start worker pool (fan-out workers)
	numWorkers := 5
	if len(locations) < numWorkers {
		numWorkers = len(locations)
	}

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for req := range requestChan {
				select {
				case <-ctx.Done():
					resultChan <- BatchForecastResult{
						Lat:   req.Lat,
						Lon:   req.Lon,
						Error: ctx.Err(),
					}
					return
				default:
					forecast, err := GetWeatherForecastWithContext(ctx, req.Lat, req.Lon)
					resultChan <- BatchForecastResult{
						Lat:      req.Lat,
						Lon:      req.Lon,
						Forecast: forecast,
						Error:    err,
					}
				}
			}
		}()
	}

	// Fan-in: Close result channel when all workers done
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Collect results (fan-in)
	results := make([]BatchForecastResult, 0, len(locations))
	for result := range resultChan {
		results = append(results, result)
	}

	return results
}

// LoadStateBoundaries loads the state boundaries from the JSON file so we can use them
func LoadStateBoundaries() (StateBoundaries, error) {
	data, err := os.ReadFile("state_boundaries.json")
	if err != nil {
		return nil, fmt.Errorf("failed to read state boundaries file: %v", err)
	}

	var boundaries StateBoundaries
	if err := json.Unmarshal(data, &boundaries); err != nil {
		return nil, fmt.Errorf("failed to parse state boundaries: %v", err)
	}

	return boundaries, nil
}

// CheckUSCoordinate checks if coordinates are within US boundaries and returns the state name
func CheckUSCoordinate(lat, lon float64) (bool, string) {
	boundaries, err := LoadStateBoundaries()
	if err != nil {
		return false, ""
	}

	// Check if coordinates fall within any state boundary
	for _, boundary := range boundaries {
		if lat >= boundary.MinLat && lat <= boundary.MaxLat &&
			lon >= boundary.MinLng && lon <= boundary.MaxLng {
			return true, boundary.Name
		}
	}

	return false, ""
}

// GetLocationName fetches location information using OpenStreetMap Nominatim API
func GetLocationName(lat, lon float64) (string, error) {
	return GetLocationNameWithContext(context.Background(), lat, lon)
}

// GetLocationNameWithContext fetches location information with context support
func GetLocationNameWithContext(ctx context.Context, lat, lon float64) (string, error) {
	url := fmt.Sprintf("https://nominatim.openstreetmap.org/reverse?format=json&lat=%.6f&lon=%.6f&addressdetails=1", lat, lon)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return "", fmt.Errorf("failed to create request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("failed to get location data: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Drain response body to allow connection reuse
		io.Copy(io.Discard, resp.Body)
		return "", fmt.Errorf("geocoding API returned status: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to read location response: %v", err)
	}

	var locationInfo LocationInfo
	if err := json.Unmarshal(body, &locationInfo); err != nil {
		return "", fmt.Errorf("failed to parse location response: %v", err)
	}

	// Build a readable location string
	var locationParts []string

	if locationInfo.Address.City != "" {
		locationParts = append(locationParts, locationInfo.Address.City)
	}
	if locationInfo.Address.State != "" {
		locationParts = append(locationParts, locationInfo.Address.State)
	}
	if locationInfo.Address.Country != "" {
		locationParts = append(locationParts, locationInfo.Address.Country)
	}

	if len(locationParts) == 0 {
		// Fallback to display name if address parsing fails
		return locationInfo.DisplayName, nil
	}

	return strings.Join(locationParts, ", "), nil
}

// GetTemperatureType categorizes temperature as hot, cold, or moderate
func GetTemperatureType(temperature int, unit string) string {
	// Convert to Fahrenheit for consistent categorization
	if unit == "C" {
		temperature = int(float64(temperature)*9/5 + 32)
	}

	if temperature >= 80 {
		return "hot"
	} else if temperature <= 50 {
		return "cold"
	} else {
		return "moderate"
	}
}

// GetGridPoints fetches grid information for a location from the National Weather Service API
func GetGridPoints(lat, lon float64) (string, int, int, error) {
	return GetGridPointsWithContext(context.Background(), lat, lon)
}

// GetGridPointsWithContext fetches grid information with context support
func GetGridPointsWithContext(ctx context.Context, lat, lon float64) (string, int, int, error) {
	gridURL := fmt.Sprintf("https://api.weather.gov/points/%.4f,%.4f", lat, lon)

	req, err := http.NewRequestWithContext(ctx, "GET", gridURL, nil)
	if err != nil {
		return "", 0, 0, fmt.Errorf("failed to create request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", 0, 0, fmt.Errorf("failed to get grid points: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Drain response body to allow connection reuse
		io.Copy(io.Discard, resp.Body)
		return "", 0, 0, fmt.Errorf("grid points API returned status: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", 0, 0, fmt.Errorf("failed to read grid points response: %v", err)
	}

	var gridResponse struct {
		Properties struct {
			GridID string `json:"gridId"`
			GridX  int    `json:"gridX"`
			GridY  int    `json:"gridY"`
		} `json:"properties"`
	}

	if err := json.Unmarshal(body, &gridResponse); err != nil {
		return "", 0, 0, fmt.Errorf("failed to parse grid points response: %v", err)
	}

	return gridResponse.Properties.GridID, gridResponse.Properties.GridX, gridResponse.Properties.GridY, nil
}

// GetWeatherData fetches weather forecast data from the National Weather Service API
func GetWeatherData(gridID string, gridX, gridY int) (*WeatherResponse, error) {
	return GetWeatherDataWithContext(context.Background(), gridID, gridX, gridY)
}

// GetWeatherDataWithContext fetches weather forecast data with context support
func GetWeatherDataWithContext(ctx context.Context, gridID string, gridX, gridY int) (*WeatherResponse, error) {
	forecastURL := fmt.Sprintf("https://api.weather.gov/gridpoints/%s/%d,%d/forecast", gridID, gridX, gridY)

	req, err := http.NewRequestWithContext(ctx, "GET", forecastURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to get forecast: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Drain response body to allow connection reuse
		io.Copy(io.Discard, resp.Body)
		return nil, fmt.Errorf("forecast API returned status: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read forecast response: %v", err)
	}

	var weatherResp WeatherResponse
	if err := json.Unmarshal(body, &weatherResp); err != nil {
		return nil, fmt.Errorf("failed to parse forecast response: %v", err)
	}

	if len(weatherResp.Properties.Periods) == 0 {
		return nil, fmt.Errorf("no forecast periods available")
	}

	return &weatherResp, nil
}

// gridPointsResult holds the result of GetGridPoints call
type gridPointsResult struct {
	gridID string
	gridX  int
	gridY  int
	err    error
}

// locationResult holds the result of GetLocationName call
type locationResult struct {
	name string
	err  error
}

// GetWeatherForecast fetches weather data from the National Weather Service API
// Uses caching and rate limiting for optimal performance
func GetWeatherForecast(lat, lon float64) (*WeatherForecast, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return GetWeatherForecastWithContext(ctx, lat, lon)
}

// getCacheKey generates a cache key from coordinates
func getCacheKey(lat, lon float64) string {
	return fmt.Sprintf("%.4f,%.4f", lat, lon)
}

// GetWeatherForecastWithContext fetches weather data with context support for cancellation/timeouts
// Implements caching, rate limiting, and concurrent API calls
func GetWeatherForecastWithContext(ctx context.Context, lat, lon float64) (*WeatherForecast, error) {
	// Check cache first
	cacheKey := getCacheKey(lat, lon)
	if cached, ok := weatherCache.Get(cacheKey, false); ok {
		return cached.(*WeatherForecast), nil
	}

	// Acquire rate limiter permit
	if err := apiRateLimiter.Acquire(ctx); err != nil {
		return nil, fmt.Errorf("rate limit exceeded: %v", err)
	}
	defer apiRateLimiter.Release()

	// Create channels for results
	gridChan := make(chan gridPointsResult, 1)
	locationChan := make(chan locationResult, 1)

	// Start concurrent calls for grid points and location name
	go func() {
		gridID, gridX, gridY, err := GetGridPointsWithContext(ctx, lat, lon)
		select {
		case gridChan <- gridPointsResult{gridID, gridX, gridY, err}:
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		locationName, err := GetLocationNameWithContext(ctx, lat, lon)
		if err != nil {
			// If we can't get location name, continue without it
			locationName = "Unknown Location"
		}
		select {
		case locationChan <- locationResult{locationName, err}:
		case <-ctx.Done():
			return
		}
	}()

	// Wait for both results using select
	var gridRes gridPointsResult
	var locationRes locationResult
	gridReceived := false
	locationReceived := false

	for !gridReceived || !locationReceived {
		select {
		case gridRes = <-gridChan:
			gridReceived = true
		case locationRes = <-locationChan:
			locationReceived = true
		case <-ctx.Done():
			// Drain channels to prevent goroutine leaks (non-blocking)
			select {
			case <-gridChan:
			default:
			}
			select {
			case <-locationChan:
			default:
			}
			return nil, fmt.Errorf("request cancelled or timed out: %v", ctx.Err())
		}
	}

	if gridRes.err != nil {
		return nil, gridRes.err
	}

	// Get weather data (depends on grid points)
	weatherResp, err := GetWeatherDataWithContext(ctx, gridRes.gridID, gridRes.gridX, gridRes.gridY)
	if err != nil {
		return nil, err
	}

	// Get today's forecast (first period)
	today := weatherResp.Properties.Periods[0]

	forecast := &WeatherForecast{
		ShortForecast:   today.ShortForecast,
		Temperature:     today.Temperature,
		TemperatureUnit: today.TemperatureUnit,
		TemperatureType: GetTemperatureType(today.Temperature, today.TemperatureUnit),
		Location:        locationRes.name,
	}

	// Cache the result
	weatherCache.Set(cacheKey, forecast, false)

	return forecast, nil
}

// GetFullWeatherForecast fetches all weather forecast periods from the National Weather Service API
func GetFullWeatherForecast(lat, lon float64) (*FullForecast, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return GetFullWeatherForecastWithContext(ctx, lat, lon)
}

// GetFullWeatherForecastWithContext fetches all weather forecast periods with context support
// Implements caching, rate limiting, and concurrent API calls
func GetFullWeatherForecastWithContext(ctx context.Context, lat, lon float64) (*FullForecast, error) {
	// Check cache first
	cacheKey := getCacheKey(lat, lon)
	if cached, ok := weatherCache.Get(cacheKey, true); ok {
		return cached.(*FullForecast), nil
	}

	// Acquire rate limiter permit
	if err := apiRateLimiter.Acquire(ctx); err != nil {
		return nil, fmt.Errorf("rate limit exceeded: %v", err)
	}
	defer apiRateLimiter.Release()

	// Create channels for results
	gridChan := make(chan gridPointsResult, 1)
	locationChan := make(chan locationResult, 1)

	// Start concurrent calls for grid points and location name
	go func() {
		gridID, gridX, gridY, err := GetGridPointsWithContext(ctx, lat, lon)
		select {
		case gridChan <- gridPointsResult{gridID, gridX, gridY, err}:
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		locationName, err := GetLocationNameWithContext(ctx, lat, lon)
		if err != nil {
			// If we can't get location name, continue without it
			locationName = "Unknown Location"
		}
		select {
		case locationChan <- locationResult{locationName, err}:
		case <-ctx.Done():
			return
		}
	}()

	// Wait for both results using select
	var gridRes gridPointsResult
	var locationRes locationResult
	gridReceived := false
	locationReceived := false

	for !gridReceived || !locationReceived {
		select {
		case gridRes = <-gridChan:
			gridReceived = true
		case locationRes = <-locationChan:
			locationReceived = true
		case <-ctx.Done():
			// Drain channels to prevent goroutine leaks (non-blocking)
			select {
			case <-gridChan:
			default:
			}
			select {
			case <-locationChan:
			default:
			}
			return nil, fmt.Errorf("request cancelled or timed out: %v", ctx.Err())
		}
	}

	if gridRes.err != nil {
		return nil, gridRes.err
	}

	// Get weather data (depends on grid points)
	weatherResp, err := GetWeatherDataWithContext(ctx, gridRes.gridID, gridRes.gridX, gridRes.gridY)
	if err != nil {
		return nil, err
	}

	// Process periods concurrently using channels and worker pool pattern
	periods := processPeriodsConcurrently(ctx, weatherResp.Properties.Periods)

	forecast := &FullForecast{
		Location: locationRes.name,
		Periods:  periods,
	}

	// Cache the result
	weatherCache.Set(cacheKey, forecast, true)

	return forecast, nil
}

// processPeriodsConcurrently processes weather periods in parallel using channels
func processPeriodsConcurrently(ctx context.Context, periods []WeatherPeriod) []ForecastPeriod {
	if len(periods) == 0 {
		return []ForecastPeriod{}
	}

	// Create a buffered channel for results
	resultChan := make(chan ForecastPeriod, len(periods))

	// Process each period concurrently
	var wg sync.WaitGroup
	for _, period := range periods {
		wg.Add(1)
		go func(p WeatherPeriod) {
			defer wg.Done()
			forecastPeriod := ForecastPeriod{
				Number:                     p.Number,
				Name:                       p.Name,
				StartTime:                  p.StartTime,
				EndTime:                    p.EndTime,
				IsDaytime:                  p.IsDaytime,
				Temperature:                p.Temperature,
				TemperatureUnit:            p.TemperatureUnit,
				TemperatureTrend:           p.TemperatureTrend,
				WindSpeed:                  p.WindSpeed,
				WindDirection:              p.WindDirection,
				Icon:                       p.Icon,
				ShortForecast:              p.ShortForecast,
				DetailedForecast:           p.DetailedForecast,
				ProbabilityOfPrecipitation: p.ProbabilityOfPrecipitation.Value,
				TemperatureType:            GetTemperatureType(p.Temperature, p.TemperatureUnit),
			}
			select {
			case resultChan <- forecastPeriod:
			case <-ctx.Done():
				return
			}
		}(period)
	}

	// Close channel when all goroutines complete
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Collect results from channel - use a map to maintain order by period number
	resultMap := make(map[int]ForecastPeriod)
	collected := 0
	totalPeriods := len(periods)

	done := false
	for !done && collected < totalPeriods {
		select {
		case period, ok := <-resultChan:
			if !ok {
				// Channel closed, break out
				done = true
			} else {
				resultMap[period.Number] = period
				collected++
			}
		case <-ctx.Done():
			// Context cancelled - drain remaining channel values to prevent goroutine leaks (non-blocking)
			for {
				select {
				case <-resultChan:
					collected++
				default:
					done = true
					goto done
				}
			}
		done:
			done = true
		}
	}

	// Convert map to slice maintaining order by period number
	result := make([]ForecastPeriod, 0, len(resultMap))
	for i := 0; i < totalPeriods; i++ {
		if period, exists := resultMap[i+1]; exists {
			result = append(result, period)
		}
	}

	return result
}

// ParseAndValidateCoordinates parses and validates latitude and longitude parameters
func ParseAndValidateCoordinates(c *gin.Context) (float64, float64, error) {
	latStr := c.Query("lat")
	lonStr := c.Query("lon")

	if latStr == "" || lonStr == "" {
		return 0, 0, fmt.Errorf("both latitude (lat) and longitude (lon) parameters are required")
	}

	lat, err := strconv.ParseFloat(latStr, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid latitude parameter")
	}

	lon, err := strconv.ParseFloat(lonStr, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid longitude parameter")
	}

	// Validate coordinate ranges
	if lat < -90 || lat > 90 {
		return 0, 0, fmt.Errorf("latitude must be between -90 and 90")
	}

	if lon < -180 || lon > 180 {
		return 0, 0, fmt.Errorf("longitude must be between -180 and 180")
	}

	return lat, lon, nil
}

// ValidateUSCoordinates validates that coordinates are within US boundaries
func ValidateUSCoordinates(lat, lon float64) error {
	isUS, stateName := CheckUSCoordinate(lat, lon)
	if !isUS {
		// Try to get location name for the error message
		locationName, err := GetLocationName(lat, lon)
		if err != nil {
			locationName = "Unknown Location"
		}

		if stateName != "" {
			return fmt.Errorf("coordinates are outside US boundaries. Nearest state: %s. Location: %s", stateName, locationName)
		} else {
			return fmt.Errorf("coordinates are outside US boundaries. Location: %s", locationName)
		}
	}
	return nil
}

// SendErrorResponse sends a standardized error response
func SendErrorResponse(c *gin.Context, statusCode int, message string) {
	c.JSON(statusCode, gin.H{"error": message})
}
