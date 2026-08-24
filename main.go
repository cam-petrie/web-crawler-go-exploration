package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// CrawlJob represents a URL and its depth in the crawl tree
type CrawlJob struct {
	URL   string
	Depth int
}

type SafeVisited struct {
	mu      sync.Mutex
	visited map[string]bool
}

func (v *SafeVisited) Visit(urlStr string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.visited[urlStr] {
		return true
	}
	v.visited[urlStr] = true
	return false
}

func fetch(ctx context.Context, targetURL string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, err
	}

	// User-Agent header identifies our polite crawler
	req.Header.Set("User-Agent", "Go-Learning-Crawler/1.0")

	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET failed: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("bad status: %s", resp.Status)
	}

	return resp.Body, nil
}

func extractLinks(baseURL string, body io.Reader, targetHost string) ([]string, error) {
	parsedBase, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid base URL: %w", err)
	}

	var links []string
	tokenizer := html.NewTokenizer(body)

	for {
		tokenType := tokenizer.Next()

		switch tokenType {
		case html.ErrorToken:
			err := tokenizer.Err()
			if err == io.EOF {
				return links, nil
			}
			return nil, err

		case html.StartTagToken, html.SelfClosingTagToken:
			token := tokenizer.Token()

			if token.Data == "a" {
				for _, attr := range token.Attr {
					if attr.Key == "href" {
						resolvedURL, err := parsedBase.Parse(attr.Val)
						if err != nil {
							continue
						}

						// <-- UPDATE THIS CONDITION HERE -->
						if (resolvedURL.Scheme == "https" || resolvedURL.Scheme == "http") &&
							strings.HasSuffix(resolvedURL.Host, targetHost) &&
							isHTMLTarget(resolvedURL) { // Filter out binary files

							resolvedURL.Fragment = ""
							links = append(links, resolvedURL.String())
						}
					}
				}
			}
		}
	}
}

func worker(ctx context.Context, id int, workQueue chan CrawlJob, visited *SafeVisited, wg *sync.WaitGroup, rateLimiter <-chan time.Time, maxDepth int, targetHost string) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			// Context canceled (timeout reached or manual stop)
			return

		case job, ok := <-workQueue:
			if !ok {
				return
			}

			// Respect the rate-limiter tick before making requests
			<-rateLimiter

			fmt.Printf("[Worker %d | Depth %d] Crawling: %s\n", id, job.Depth, job.URL)

			body, err := fetch(ctx, job.URL)
			if err != nil {
				log.Printf("[Worker %d] Error fetching %s: %v\n", id, job.URL, err)
				continue
			}

			links, err := extractLinks(job.URL, body, targetHost)
			body.Close()
			if err != nil {
				log.Printf("[Worker %d] Error extracting links from %s: %v\n", id, job.URL, err)
				continue
			}

			// Don't enqueue child links if we've reached max depth level
			if job.Depth >= maxDepth {
				continue
			}

			for _, link := range links {
				if !visited.Visit(link) {
					wg.Add(1)
					go func(l string, d int) {
						select {
						case workQueue <- CrawlJob{URL: l, Depth: d}:
						case <-ctx.Done():
							wg.Done()
						}
					}(link, job.Depth+1)
				}
			}
		}
	}
}

// Add this helper function at package level
func isHTMLTarget(u *url.URL) bool {
	ignoredExts := []string{".zip", ".tar.gz", ".pkg", ".msi", ".dmg", ".pdf", ".png", ".jpg"}
	path := strings.ToLower(u.Path)
	for _, ext := range ignoredExts {
		if strings.HasSuffix(path, ext) {
			return false
		}
	}
	return true
}

func main() {
	seedURL := "https://go.dev"
	maxDepth := 2
	workerCount := 5

	// Global timeout for the crawler process
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	parsedSeed, _ := url.Parse(seedURL)
	targetHost := parsedSeed.Host // Matches "go.dev"

	visited := &SafeVisited{visited: make(map[string]bool)}
	workQueue := make(chan CrawlJob, 5000)

	// Rate limiter channel: ticks every 100 milliseconds across all workers
	rateLimiter := time.Tick(100 * time.Millisecond)

	var wg sync.WaitGroup

	visited.Visit(seedURL)
	wg.Add(1)
	workQueue <- CrawlJob{URL: seedURL, Depth: 0}

	for i := 1; i <= workerCount; i++ {
		go worker(ctx, i, workQueue, visited, &wg, rateLimiter, maxDepth, targetHost)
	}

	// Monitor work completion in background
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		fmt.Println("\nFinished crawling all queued links within depth limit!")
	case <-ctx.Done():
		fmt.Println("\nReached overall context timeout (30s limit). Shutting down workers.")
	}

	close(workQueue)
	fmt.Printf("Total unique pages tracked: %d\n", len(visited.visited))
}
