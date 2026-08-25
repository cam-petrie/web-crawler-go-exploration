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

                    [ Seed / Extracted URLs ]
                                │
                                ▼
                     ┌────────────────────┐
                     │   URL Normalizer   │
                     └──────────┬─────────┘
                                │
                                ▼
                     ┌────────────────────┐
                     │    Deduplicator    │ ◄─── (sync.Mutex + map[string]struct{})
                     └──────────┬─────────┘
                                │ (If unseen)
                                ▼
                     ┌────────────────────┐
                     │     Work Queue     │ (Buffered Channel)
                     └──────────┬─────────┘
                                │
           ┌────────────────────┼────────────────────┐
           ▼                    ▼                    ▼
  ┌────────────────┐   ┌────────────────┐   ┌────────────────┐
  │    Worker 1    │   │    Worker 2    │   │    Worker N    │
  └───────┬────────┘   └───────┬────────┘   └───────┬────────┘
          │                    │                    │
          └────────────────────┼────────────────────┘
                               │
                               ▼
                     ┌────────────────────┐
                     │ Rate Limiter / HTTP│
                     └────────────────────┘

---

## Getting Started

### Prerequisites

- **Go:** 1.20 or later

### Installation

1. Clone the repository:
   ```bash
   git clone [https://github.com/your-username/go-web-crawler.git](https://github.com/your-username/go-web-crawler.git)
   cd go-web-crawler