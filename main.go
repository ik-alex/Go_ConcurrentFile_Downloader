package main

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
)

type Result struct {
	Filename string
	URL      string
	Err      error
	Size     int64
}

// --------------------
// Single file download
// --------------------
func downloadFile(urlStr string, destDir string) Result {
	u, err := url.Parse(urlStr)
	if err != nil {
		return Result{URL: urlStr, Err: fmt.Errorf("invalid URL: %w", err)}
	}

	filename := filepath.Base(u.Path)
	filePath := filepath.Join(destDir, filename)

	// Ensure directory exists
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return Result{URL: urlStr, Err: fmt.Errorf("failed to create directory: %w", err)}
	}

	// Handle duplicate filenames safely
	filePath = uniqueFilePath(filePath)
	filename = filepath.Base(filePath)

	resp, err := http.Get(urlStr)
	if err != nil {
		return Result{URL: urlStr, Err: fmt.Errorf("download failed: %w", err)}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return Result{URL: urlStr, Err: fmt.Errorf("bad status: %s", resp.Status)}
	}

	outFile, err := os.Create(filePath)
	if err != nil {
		return Result{URL: urlStr, Err: fmt.Errorf("file creation failed: %w", err)}
	}
	defer outFile.Close()

	size, err := io.Copy(outFile, resp.Body)
	if err != nil {
		return Result{URL: urlStr, Err: fmt.Errorf("file save failed: %w", err)}
	}

	return Result{
		Filename: filename,
		URL:      urlStr,
		Size:     size,
		Err:      nil,
	}
}

// ------------------------------------
// Generate unique file name if exists
// ------------------------------------
func uniqueFilePath(path string) string {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return path
	}

	ext := filepath.Ext(path)
	name := path[:len(path)-len(ext)]

	for i := 1; ; i++ {
		newPath := fmt.Sprintf("%s_%d%s", name, i, ext)
		if _, err := os.Stat(newPath); os.IsNotExist(err) {
			return newPath
		}
	}
}

// ------------------------------------
// Concurrent multi-file downloader
// ------------------------------------
func downloadMultipleFiles(urls []string, destDir string, maxConcurrency int) ([]Result, error) {

	if maxConcurrency <= 0 {
		return nil, fmt.Errorf("maxConcurrency must be > 0")
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, maxConcurrency)
	resultsChan := make(chan Result, len(urls))

	for _, u := range urls {
		wg.Add(1)

		go func(url string) {
			defer wg.Done()

			// Acquire semaphore slot
			sem <- struct{}{}
			defer func() { <-sem }()

			result := downloadFile(url, destDir)
			resultsChan <- result

		}(u)
	}

	// Close results channel after all workers finish
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	var results []Result
	var failed int

	for res := range resultsChan {
		if res.Err != nil {
			fmt.Printf("✗ Failed: %s -> %v\n", res.URL, res.Err)
			failed++
		} else {
			fmt.Printf("✓ Downloaded: %s (%.2f KB)\n",
				res.Filename,
				float64(res.Size)/1024,
			)
		}
		results = append(results, res)
	}

	if failed > 0 {
		return results, fmt.Errorf("%d file(s) failed", failed)
	}

	return results, nil
}

// --------------------
// MAIN
// --------------------
func main() {
	urls := []string{
		"https://www.w3.org/WAI/ER/tests/xhtml/testfiles/resources/pdf/dummy.pdf",
		"https://cdn-hednb.nitrocdn.com/yYolPsxkHfeoqRKSyqGQlaFpLZMHhVYI/assets/images/optimized/rev-23c0ecc/hpe-photos.s3.us-east-2.amazonaws.com/wp-content/uploads/2025/02/Hennessey-2024-Ford-Mustang-GT-for-Sale-Black-0554-2.jpg",
		"https://cdn-hednb.nitrocdn.com/yYolPsxkHfeoqRKSyqGQlaFpLZMHhVYI/assets/images/optimized/rev-23c0ecc/hpe-photos.s3.us-east-2.amazonaws.com/wp-content/uploads/2025/02/Hennessey-2024-Ford-Mustang-GT-for-Sale-Black-0554-4.jpg",
	}

	results, err := downloadMultipleFiles(urls, "downloads", 3)

	fmt.Println()
	if err != nil {
		fmt.Printf("Completed with errors: %v\n", err)
	} else {
		fmt.Printf("Successfully downloaded %d files\n", len(results))
	}
}
