package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// SafeVisited handles thread-safe tracking of visited URLs
type SafeVisited struct {
	mu      sync.Mutex
	visited map[string]bool
}

// Visit checks if a URL was seen, and marks it visited if not.
// Returns true if the URL was ALREADY visited.
func (v *SafeVisited) Visit(urlStr string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.visited[urlStr] {
		return true
	}
	v.visited[urlStr] = true
	return false
}

func fetch(targetURL string) (io.ReadCloser, error) {
	// Simple client timeout so workers don't hang indefinitely on slow pages
	client := http.Client{Timeout: 5 * time.Second}

	resp, err := client.Get(targetURL)
	if err != nil {
		return nil, fmt.Errorf("GET failed: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("bad status: %s", resp.Status)
	}

	return resp.Body, nil
}

func extractLinks(baseURL string, body io.Reader) ([]string, error) {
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

						// Restrict to same host domain to prevent crawling the entire web
						if resolvedURL.Scheme == "https" && resolvedURL.Host == parsedBase.Host {
							links = append(links, resolvedURL.String())
						}
					}
				}
			}
		}
	}
}

// worker listens on workQueue for URLs, fetches/extracts, and sends new links back to workQueue
func worker(id int, workQueue chan string, visited *SafeVisited, wg *sync.WaitGroup) {
	defer wg.Done()

	for currentURL := range workQueue {
		fmt.Printf("[Worker %d] Crawling: %s\n", id, currentURL)

		body, err := fetch(currentURL)
		if err != nil {
			log.Printf("[Worker %d] Error fetching %s: %v\n", id, currentURL, err)
			continue
		}

		links, err := extractLinks(currentURL, body)
		body.Close() // Explicitly close when done processing
		if err != nil {
			log.Printf("[Worker %d] Error extracting links from %s: %v\n", id, currentURL, err)
			continue
		}

		// Dispatch discovered links to the queue if not already visited
		for _, link := range links {
			if !visited.Visit(link) {
				wg.Add(1)
				go func(l string) {
					workQueue <- l
				}(link)
			}
		}
	}
}

func main() {
	seedURL := "https://golang.org"
	workerCount := 5 // Number of concurrent worker goroutines

	visited := &SafeVisited{visited: make(map[string]bool)}
	workQueue := make(chan string, 1000)

	var wg sync.WaitGroup

	// Mark seed URL visited and queue it
	visited.Visit(seedURL)
	wg.Add(1)
	workQueue <- seedURL

	// Start worker pool
	for i := 1; i <= workerCount; i++ {
		go worker(i, workQueue, visited, &wg)
	}

	// Wait in a separate goroutine for all work to finish, then close channel
	go func() {
		wg.Wait()
		close(workQueue)
	}()

	// Block main until workQueue is closed and drained
	<-workQueue
	fmt.Printf("\nDone! Discovered and crawled %d unique pages.\n", len(visited.visited))
}
