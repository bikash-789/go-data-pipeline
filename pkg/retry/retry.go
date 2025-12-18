package retry

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"time"
)

type Config struct {
	MaxAttempts        int
	InitialInterval    time.Duration
	MaxInterval        time.Duration
	BackoffMultiplier  float64
	RandomizationFactor float64
}

func DefaultConfig() Config {
	return Config{
		MaxAttempts:        3,
		InitialInterval:    1 * time.Second,
		MaxInterval:        30 * time.Second,
		BackoffMultiplier:  2.0,
		RandomizationFactor: 0.5,
	}
}

type RetryableFunc func(ctx context.Context) error

type RetryableFuncWithResult[T any] func(ctx context.Context) (T, error)

func Do(ctx context.Context, config Config, fn RetryableFunc) error {
	var lastErr error

	for attempt := 1; attempt <= config.MaxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if err := fn(ctx); err != nil {
			lastErr = err

			if !IsRetryable(err) {
				return fmt.Errorf("non-retryable error on attempt %d: %w", attempt, err)
			}

			if attempt == config.MaxAttempts {
				return fmt.Errorf("max attempts (%d) reached: %w", config.MaxAttempts, lastErr)
			}

			sleepDuration := calculateBackoff(config, attempt)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleepDuration):
			}
		} else {
			return nil
		}
	}

	return lastErr
}

func DoWithResult[T any](ctx context.Context, config Config, fn RetryableFuncWithResult[T]) (T, error) {
	var lastErr error
	var zero T

	for attempt := 1; attempt <= config.MaxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		default:
		}

		result, err := fn(ctx)
		if err != nil {
			lastErr = err

			if !IsRetryable(err) {
				return zero, fmt.Errorf("non-retryable error on attempt %d: %w", attempt, err)
			}

			if attempt == config.MaxAttempts {
				return zero, fmt.Errorf("max attempts (%d) reached: %w", config.MaxAttempts, lastErr)
			}

			sleepDuration := calculateBackoff(config, attempt)
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-time.After(sleepDuration):
			}
		} else {
			return result, nil
		}
	}

	return zero, lastErr
}

func calculateBackoff(config Config, attempt int) time.Duration {
	backoff := float64(config.InitialInterval) * math.Pow(config.BackoffMultiplier, float64(attempt-1))

	if config.MaxInterval > 0 && backoff > float64(config.MaxInterval) {
		backoff = float64(config.MaxInterval)
	}

	if config.RandomizationFactor > 0 {
		delta := backoff * config.RandomizationFactor
		min := backoff - delta
		max := backoff + delta
		backoff = min + (rand.Float64() * (max - min))
	}

	return time.Duration(backoff)
}

type RetryableError struct {
	Err       error
	Retryable bool
}

func (e *RetryableError) Error() string {
	return e.Err.Error()
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

func NewRetryableError(err error) *RetryableError {
	return &RetryableError{Err: err, Retryable: true}
}

func NewNonRetryableError(err error) *RetryableError {
	return &RetryableError{Err: err, Retryable: false}
}

func IsRetryable(err error) bool {
	if re, ok := err.(*RetryableError); ok {
		return re.Retryable
	}
	return true
}

