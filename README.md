# Go Web Crawler

A high-performance, concurrent web crawler built in Go. Featuring thread-safe URL deduplication, configurable worker pools, per-domain rate limiting, and URL normalization.

## Features

- **Concurrent Worker Pool:** Efficiently processes URLs across multiple goroutines using Go channels.
- **Thread-Safe Deduplication:** Prevents duplicate network requests and URL enqueuing using `sync.Mutex` with zero-allocation `struct{}` maps.
- **URL Normalization:** Standardizes URLs prior to deduplication (lowercasing hostnames, removing fragment identifiers `#`, and stripping trailing slashes).
- **Polite Crawling:** Built-in rate limiting using `time.Ticker` to prevent hitting target host rate limits (`429 Too Many Requests`).
- **Graceful Orchestration:** Tracks active jobs using `sync.WaitGroup` to allow clean completion and shutdown.

---

## Architecture Overview