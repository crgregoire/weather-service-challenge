package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof" // Enable pprof endpoints
	"time"

	"codechallenge/helpers"

	"github.com/gin-gonic/gin"
)

// currentForecastHandler handles the current weather forecast endpoint
func currentForecastHandler(c *gin.Context) {
	lat, lon, err := helpers.ParseAndValidateCoordinates(c)
	if err != nil {
		helpers.SendErrorResponse(c, http.StatusBadRequest, err.Error())
		return
	}

	if err := helpers.ValidateUSCoordinates(lat, lon); err != nil {
		helpers.SendErrorResponse(c, http.StatusBadRequest, err.Error())
		return
	}

	forecast, err := helpers.GetWeatherForecast(lat, lon)
	if err != nil {
		helpers.SendErrorResponse(c, http.StatusInternalServerError, fmt.Sprintf("Failed to get weather forecast: %v", err))
		return
	}

	c.JSON(http.StatusOK, forecast)
}

// weeklyForecastHandler handles the weekly weather forecast endpoint
func weeklyForecastHandler(c *gin.Context) {
	lat, lon, err := helpers.ParseAndValidateCoordinates(c)
	if err != nil {
		helpers.SendErrorResponse(c, http.StatusBadRequest, err.Error())
		return
	}

	if err := helpers.ValidateUSCoordinates(lat, lon); err != nil {
		helpers.SendErrorResponse(c, http.StatusBadRequest, err.Error())
		return
	}

	forecast, err := helpers.GetFullWeatherForecast(lat, lon)
	if err != nil {
		helpers.SendErrorResponse(c, http.StatusInternalServerError, fmt.Sprintf("Failed to get weather forecast: %v", err))
		return
	}

	c.JSON(http.StatusOK, forecast)
}

// batchForecastHandler handles batch weather forecast requests using fan-out/fan-in pattern
func batchForecastHandler(c *gin.Context) {
	var request struct {
		Locations []struct {
			Lat float64 `json:"lat" binding:"required"`
			Lon float64 `json:"lon" binding:"required"`
		} `json:"locations" binding:"required"`
	}

	if err := c.ShouldBindJSON(&request); err != nil {
		helpers.SendErrorResponse(c, http.StatusBadRequest, fmt.Sprintf("Invalid request: %v", err))
		return
	}

	if len(request.Locations) == 0 {
		helpers.SendErrorResponse(c, http.StatusBadRequest, "At least one location is required")
		return
	}

	// Convert to LocationRequest slice
	locations := make([]helpers.LocationRequest, len(request.Locations))
	for i, loc := range request.Locations {
		locations[i] = helpers.LocationRequest{
			Lat: loc.Lat,
			Lon: loc.Lon,
		}
	}

	// Process batch requests concurrently
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()

	results := helpers.GetBatchWeatherForecasts(ctx, locations)

	c.JSON(http.StatusOK, gin.H{
		"results": results,
		"count":   len(results),
	})
}

func main() {
	router := gin.Default()

	// Enable pprof endpoints (only accessible via http.DefaultServeMux)
	// These will be available at http://localhost:8080/debug/pprof/*
	go func() {
		// pprof endpoints are automatically registered with http.DefaultServeMux
		// We need to serve them on a different port or integrate with Gin
		// For simplicity, we'll serve pprof on a separate port
		http.ListenAndServe("localhost:6060", nil)
	}()

	// add CORS middleware, debating making a front end application for this for fun
	router.Use(func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Content-Type")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(http.StatusOK)
			return
		}

		c.Next()
	})

	// current weather forecast endpoint (first returned period, aka current time)
	router.GET("/weather", currentForecastHandler)

	// weekly weather forecast endpoint (all periods)
	router.GET("/weather/forecast", weeklyForecastHandler)

	// batch weather forecast endpoint (fan-out/fan-in pattern)
	router.POST("/weather/batch", batchForecastHandler)

	// health check endpoint, because this API is definitely production ready ;)
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status": "healthy",
		})
	})

	fmt.Println("Weather service starting on :8080")
	fmt.Println("Usage: GET /weather?lat=40.7128&lon=-74.0060 for New York City's forecast")
	fmt.Println("Usage: GET /weather/forecast?lat=40.7128&lon=-74.0060 for the next seven days")
	fmt.Println("Note: Only US coordinates (including Hawaii and Alaska) are supported")

	if err := router.Run(":8080"); err != nil {
		panic(fmt.Sprintf("Failed to start server: %v", err))
	}
}
