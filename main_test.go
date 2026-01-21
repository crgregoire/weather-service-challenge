package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"codechallenge/helpers"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
)

func setupTestRouter() *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.Default()
	r.GET("/weather", currentForecastHandler)
	r.GET("/weather/forecast", weeklyForecastHandler)
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})
	return r
}

func TestHealthEndpoint(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/health", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Equal(t, "healthy", response["status"])
}

func TestWeatherEndpointMissingParams(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "parameters are required")
}

func TestWeatherEndpointInvalidParams(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather?lat=invalid&lon=123", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "invalid latitude parameter")
}

func TestWeatherEndpointNonUSCoordinates(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather?lat=51.5074&lon=-0.1278", nil) // London
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "coordinates are outside US boundaries")
}

func TestFullForecastEndpointMissingParams(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather/forecast", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "parameters are required")
}

func TestFullForecastEndpointInvalidParams(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather/forecast?lat=invalid&lon=123", nil)
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "invalid latitude parameter")
}

func TestFullForecastEndpointNonUSCoordinates(t *testing.T) {
	r := setupTestRouter()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/weather/forecast?lat=51.5074&lon=-0.1278", nil) // London
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var response map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &response)
	assert.Contains(t, response["error"], "coordinates are outside US boundaries")
}

func TestGetTemperatureType(t *testing.T) {
	assert.Equal(t, "hot", helpers.GetTemperatureType(85, "F"))
	assert.Equal(t, "cold", helpers.GetTemperatureType(45, "F"))
	assert.Equal(t, "moderate", helpers.GetTemperatureType(70, "F"))
}

func TestCheckUSCoordinate(t *testing.T) {
	isUS, _ := helpers.CheckUSCoordinate(40.7128, -74.0060) // New York
	assert.True(t, isUS)

	isUS, _ = helpers.CheckUSCoordinate(51.5074, -0.1278) // London
	assert.False(t, isUS)
}
