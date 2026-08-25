package main

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// --- 1. Thread-Safe Deduplicator ---

type Deduper struct {
	mu      sync.Mutex
	visited map[string]struct{}
}

func NewDeduper() *Deduper {
	return &Deduper{visited: make(map[string]struct{})}
}

func (d *Deduper) TryAdd(rawURL string) (string, bool) {
	norm, err := normalizeURL(rawURL)
	if err != nil {
		return "", false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.visited[norm]; exists {
		return norm, false
	}
	d.visited[norm] = struct{}{}
	return norm, true
}

// Updated signature to return (string, error)
func normalizeURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err // Line 26: err is type error, checking against nil works
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("unsupported scheme: %s", u.Scheme)
	}

	u.Host = strings.ToLower(u.Host)
	u.Fragment = "" // Strip anchor tags (#section)
	if strings.HasSuffix(u.Path, "/") && len(u.Path) > 1 {
		u.Path = strings.TrimSuffix(u.Path, "/")
	}

	return u.String(), nil // Line 43: return nil (type error) instead of bool
}

// --- 2. Crawler Engine ---

type Crawler struct {
	deduper     *Deduper
	workQueue   chan string
	wg          sync.WaitGroup
	httpClient  *http.Client
	rateLimiter *time.Ticker
}

func NewCrawler(workerCount int, requestsPerSec int) *Crawler {
	return &Crawler{
		deduper:   NewDeduper(),
		workQueue: make(chan string, 10000), // Buffered work queue
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
		rateLimiter: time.NewTicker(time.Second / time.Duration(requestsPerSec)),
	}
}

func (c *Crawler) Submit(rawURL string) {
	if normalized, added := c.deduper.TryAdd(rawURL); added {
		c.wg.Add(1)
		c.workQueue <- normalized
	}
}

func (c *Crawler) Start(workerCount int) {
	for i := 0; i < workerCount; i++ {
		go c.worker(i)
	}
}

func (c *Crawler) worker(id int) {
	for targetURL := range c.workQueue {
		<-c.rateLimiter.C // Respect rate limiting

		c.processURL(id, targetURL)
		c.wg.Done()
	}
}

func (c *Crawler) processURL(workerID int, targetURL string) {
	fmt.Printf("[Worker %d] Fetching: %s\n", workerID, targetURL)

	// Fetch logic (HTTP GET)
	req, err := http.NewRequest("GET", targetURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", "GoCrawler/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return
	}

	// Mock extracted URLs from HTML response body
	discoveredLinks := []string{
		targetURL + "/about",
		"https://pkg.go.dev/std",
		targetURL, // Duplicate link on same page
	}

	// Feed newly discovered links back into the crawler
	for _, link := range discoveredLinks {
		c.Submit(link)
	}
}

func (c *Crawler) WaitAndClose() {
	c.wg.Wait()
	close(c.workQueue)
	c.rateLimiter.Stop()
}

// --- 3. Execution ---

func dedup() {
	crawler := NewCrawler(4, 5) // 4 workers, max 5 requests/sec

	// Start workers
	crawler.Start(4)

	// Seed initial URL
	crawler.Submit("https://pkg.go.dev")

	// Wait for all queued and discovered tasks to complete
	crawler.WaitAndClose()
	fmt.Println("Crawling complete.")
}
