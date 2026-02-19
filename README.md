## Go Concurrent File Downloader

This project demomstrates the use of go-routine and go-channels in exucting the download of multi files. It does this by creating a single download function that servers as a trigger to download a file, then wrap this function into a go-routine process for processing the url's concurrently. The channel result collects all the go-routine data.  

:brain: What this project demonstrates
- using sync.WaitGroup for coordination
- using channel as a data pipeline for go-routines
- error handling
- concurrency control(rate limiting) using semaphore

:warning: To prevent go-routine crash;
- rate limiter:  make(chan struct{}, maxConcurrent)
Each download acquires a slot before starting and releases it when done. This ensures the system never spawns unlimited goroutines.

