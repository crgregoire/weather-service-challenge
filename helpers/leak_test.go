package helpers

import (
	"context"
	"runtime"
	"testing"
	"time"
)

// TestGoroutineLeak tests for goroutine leaks by checking goroutine count before and after operations
func TestGoroutineLeak(t *testing.T) {
	// Force GC to get accurate goroutine count
	runtime.GC()
	runtime.GC()
	
	// Get initial goroutine count
	initialGoroutines := runtime.NumGoroutine()
	
	// Run multiple concurrent operations
	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = GetWeatherForecastWithContext(ctx, 40.7128, -74.0060) // NYC coordinates
		cancel()
		
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = GetFullWeatherForecastWithContext(ctx2, 40.7128, -74.0060)
		cancel2()
	}
	
	// Give goroutines time to clean up
	time.Sleep(2 * time.Second)
	
	// Force GC again
	runtime.GC()
	runtime.GC()
	
	// Get final goroutine count
	finalGoroutines := runtime.NumGoroutine()
	
	// Allow some tolerance (2-3 goroutines) for test infrastructure
	leakedGoroutines := finalGoroutines - initialGoroutines
	if leakedGoroutines > 3 {
		t.Errorf("Potential goroutine leak detected: initial=%d, final=%d, leaked=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	} else {
		t.Logf("No goroutine leak detected: initial=%d, final=%d, difference=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	}
}

// TestContextCancellationLeak tests that cancelled contexts don't leak goroutines
func TestContextCancellationLeak(t *testing.T) {
	runtime.GC()
	runtime.GC()
	
	initialGoroutines := runtime.NumGoroutine()
	
	// Create and immediately cancel contexts
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately
		
		// These should handle cancellation gracefully
		_, _ = GetWeatherForecastWithContext(ctx, 40.7128, -74.0060)
		_, _ = GetFullWeatherForecastWithContext(ctx, 40.7128, -74.0060)
	}
	
	time.Sleep(1 * time.Second)
	runtime.GC()
	runtime.GC()
	
	finalGoroutines := runtime.NumGoroutine()
	leakedGoroutines := finalGoroutines - initialGoroutines
	
	if leakedGoroutines > 3 {
		t.Errorf("Goroutine leak on context cancellation: initial=%d, final=%d, leaked=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	} else {
		t.Logf("No leak on cancellation: initial=%d, final=%d, difference=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	}
}

// TestChannelLeak tests for channel-related leaks
func TestChannelLeak(t *testing.T) {
	runtime.GC()
	runtime.GC()
	
	initialGoroutines := runtime.NumGoroutine()
	
	// Test with very short timeouts to trigger cancellation paths
	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
		_, _ = GetWeatherForecastWithContext(ctx, 40.7128, -74.0060)
		cancel()
		
		ctx2, cancel2 := context.WithTimeout(context.Background(), 1*time.Nanosecond)
		_, _ = GetFullWeatherForecastWithContext(ctx2, 40.7128, -74.0060)
		cancel2()
	}
	
	time.Sleep(1 * time.Second)
	runtime.GC()
	runtime.GC()
	
	finalGoroutines := runtime.NumGoroutine()
	leakedGoroutines := finalGoroutines - initialGoroutines
	
	if leakedGoroutines > 3 {
		t.Errorf("Channel leak detected: initial=%d, final=%d, leaked=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	} else {
		t.Logf("No channel leak: initial=%d, final=%d, difference=%d", 
			initialGoroutines, finalGoroutines, leakedGoroutines)
	}
}
