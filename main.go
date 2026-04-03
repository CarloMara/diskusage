package main

import (
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

//go:embed static/*
var staticFS embed.FS

type node struct {
	Name     string  `json:"name"`
	Path     string  `json:"path"`
	Size     int64   `json:"size"`
	Children []*node `json:"children,omitempty"`
}

type scanRequest struct {
	Path string `json:"path"`
}

type scanResponse struct {
	Root      *node  `json:"root"`
	ScannedAt string `json:"scannedAt"`
	Error     string `json:"error,omitempty"`
}

func main() {
	cliPath := flag.String("cli", "", "run CLI scan on the given path and exit")
	addr := flag.String("addr", "127.0.0.1:8765", "listen address (use 127.0.0.1 only)")
	flag.Parse()

	if *cliPath != "" {
		log.Printf("Starting CLI scan for: %s", *cliPath)
		start := time.Now()
		root, err := scanDirWithProgress(*cliPath, nil)
		if err != nil {
			log.Fatalf("Scan failed: %v", err)
		}

		var countFolders func(n *node) int
		countFolders = func(n *node) int {
			if n == nil || n.Children == nil {
				return 0
			}
			count := 1 // Count this folder
			for _, c := range n.Children {
				count += countFolders(c)
			}
			return count
		}

		folderCount := countFolders(root)
		log.Printf("Scan completed in %v. Total folders (with contents): %d", time.Since(start), folderCount)
		return
	}

	host, _, err := net.SplitHostPort(*addr)
	if err != nil {
		log.Fatal(err)
	}
	if host != "127.0.0.1" && host != "localhost" {
		log.Fatal("refusing to listen on non-loopback host")
	}

	mux := http.NewServeMux()
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatal(err)
	}
	mux.HandleFunc("/api/scan", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		handleScan(w, r)
	})
	mux.HandleFunc("/api/scan/stream", handleScanStream)
	mux.Handle("/", http.FileServer(http.FS(sub)))

	log.Printf("diskusage: http://%s (local only)", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

func handleScan(w http.ResponseWriter, r *http.Request) {
	var req scanRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	path := filepath.Clean(req.Path)
	if path == "" || path == "." {
		http.Error(w, "missing path", http.StatusBadRequest)
		return
	}
	if !filepath.IsAbs(path) {
		http.Error(w, "path must be absolute", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	root, err := scanDirWithProgress(path, nil)
	resp := scanResponse{
		ScannedAt: time.Now().Format(time.RFC3339),
	}
	if err != nil {
		resp.Error = err.Error()
	} else {
		resp.Root = root
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func handleScanStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	path := filepath.Clean(r.URL.Query().Get("path"))
	if path == "" || path == "." {
		http.Error(w, "missing path", http.StatusBadRequest)
		return
	}
	if !filepath.IsAbs(path) {
		http.Error(w, "path must be absolute", http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	var lastEmit time.Time
	visit := func(p string) {
		now := time.Now()
		if now.Sub(lastEmit) < 75*time.Millisecond {
			return
		}
		lastEmit = now
		b, err := json.Marshal(map[string]string{"path": p})
		if err != nil {
			return
		}
		fmt.Fprintf(w, "event: progress\ndata: %s\n\n", b)
		flusher.Flush()
	}

	root, err := scanDirWithProgress(path, visit)
	resp := scanResponse{ScannedAt: time.Now().Format(time.RFC3339)}
	if err != nil {
		resp.Error = err.Error()
		b, encErr := json.Marshal(resp)
		if encErr != nil {
			fallback, _ := json.Marshal(scanResponse{Error: encErr.Error()})
			fmt.Fprintf(w, "event: fail\ndata: %s\n\n", fallback)
			flusher.Flush()
			return
		}
		fmt.Fprintf(w, "event: fail\ndata: %s\n\n", b)
		flusher.Flush()
		return
	}
	resp.Root = root
	out, encErr := json.Marshal(resp)
	if encErr != nil {
		fallback, _ := json.Marshal(scanResponse{
			ScannedAt: resp.ScannedAt,
			Error:     encErr.Error(),
		})
		fmt.Fprintf(w, "event: fail\ndata: %s\n\n", fallback)
		flusher.Flush()
		return
	}
	fmt.Fprintf(w, "event: done\ndata: %s\n\n", out)
	flusher.Flush()
}

var sema = make(chan struct{}, 64)

func scanDirWithProgress(path string, visit func(string)) (*node, error) {
	if visit != nil {
		visit(path)
	}
	
	sema <- struct{}{}
	fi, err := os.Lstat(path)
	<-sema
	
	if err != nil {
		return nil, err
	}
	name := filepath.Base(path)
	if path == string(filepath.Separator) {
		name = path
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return &node{Name: name, Path: path, Size: fi.Size()}, nil
	}
	if !fi.IsDir() {
		return &node{Name: name, Path: path, Size: fi.Size()}, nil
	}
	
	sema <- struct{}{}
	entries, err := os.ReadDir(path)
	<-sema
	
	if err != nil {
		return &node{Name: name, Path: path, Size: 0}, nil
	}
	var children []*node
	var total int64
	
	var wg sync.WaitGroup
	var mu sync.Mutex

	for _, e := range entries {
		full := filepath.Join(path, e.Name())
		wg.Add(1)
		go func(full string) {
			defer wg.Done()
			child, err := scanDirWithProgress(full, visit)
			if err != nil || child == nil {
				return
			}
			mu.Lock()
			children = append(children, child)
			total += child.Size
			mu.Unlock()
		}(full)
	}
	wg.Wait()

	sort.Slice(children, func(i, j int) bool {
		if children[i].Size != children[j].Size {
			return children[i].Size > children[j].Size
		}
		return children[i].Name < children[j].Name
	})
	return &node{Name: name, Path: path, Size: total, Children: children}, nil
}
