package main

import (
	"archive/tar"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/klauspost/compress/zstd"
)

type SnapshotCreateRequest struct {
	UploadUrl  string `json:"uploadUrl"`
	VolumePath string `json:"volumePath"`
}

type SnapshotRestoreRequest struct {
	DownloadUrl string `json:"downloadUrl"`
	VolumePath  string `json:"volumePath"`
}

type SnapshotEvent struct {
	Type            string `json:"type"`            // progress, complete, error
	Phase           string `json:"phase,omitempty"` // archiving, compressing, uploading, downloading, extracting
	Message         string `json:"message,omitempty"`
	Progress        int    `json:"progress,omitempty"` // 0-100
	TotalFiles      int    `json:"totalFiles,omitempty"`
	CompressedBytes int64  `json:"compressedBytes,omitempty"`
	FilesRestored   int    `json:"filesRestored,omitempty"`
	Duration        int64  `json:"duration,omitempty"` // milliseconds
	Error           string `json:"error,omitempty"`
}

func handleSnapshotCreate(w http.ResponseWriter, r *http.Request) {
	var req SnapshotCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request"}`, http.StatusBadRequest)
		return
	}

	// Set up SSE
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher, _ := w.(http.Flusher)

	sendEvent := func(event SnapshotEvent) {
		data, _ := json.Marshal(event)
		fmt.Fprintf(w, "data: %s\n\n", data)
		flusher.Flush()
	}

	startTime := time.Now()

	// Create pipe for streaming compression
	pr, pw := io.Pipe()

	// Count files and create tar.zst in goroutine
	var totalFiles int
	var archiveErr error

	go func() {
		defer pw.Close()

		// Create zstd encoder
		zw, err := zstd.NewWriter(pw, zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			archiveErr = err
			return
		}
		defer zw.Close()

		// Create tar writer
		tw := tar.NewWriter(zw)
		defer tw.Close()

		sendEvent(SnapshotEvent{Type: "progress", Phase: "archiving", Message: "Scanning files..."})

		filepath.Walk(req.VolumePath, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return nil
			}

			relPath, _ := filepath.Rel(req.VolumePath, path)
			if relPath == "." {
				return nil
			}

			// Handle symlinks
			var link string
			if info.Mode()&os.ModeSymlink != 0 {
				link, _ = os.Readlink(path)
			}

			header, err := tar.FileInfoHeader(info, link)
			if err != nil {
				return nil
			}
			header.Name = relPath

			if err := tw.WriteHeader(header); err != nil {
				return err
			}

			if !info.IsDir() && info.Mode().IsRegular() {
				f, err := os.Open(path)
				if err != nil {
					return nil
				}
				io.Copy(tw, f)
				f.Close()
				totalFiles++
			}

			return nil
		})

		sendEvent(SnapshotEvent{Type: "progress", Phase: "archiving", Message: fmt.Sprintf("Archived %d files", totalFiles), TotalFiles: totalFiles})
	}()

	// Upload to presigned URL
	sendEvent(SnapshotEvent{Type: "progress", Phase: "uploading", Message: "Uploading to R2..."})

	uploadURL, err := url.Parse(req.UploadUrl)
	if err != nil {
		sendEvent(SnapshotEvent{Type: "error", Error: "invalid upload URL"})
		return
	}

	httpReq := &http.Request{
		Method: "PUT",
		URL:    uploadURL,
		Body:   pr,
		Header: http.Header{"Content-Type": []string{"application/zstd"}},
	}

	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		sendEvent(SnapshotEvent{Type: "error", Error: err.Error()})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		sendEvent(SnapshotEvent{Type: "error", Error: fmt.Sprintf("upload failed: %s", body)})
		return
	}

	if archiveErr != nil {
		sendEvent(SnapshotEvent{Type: "error", Error: archiveErr.Error()})
		return
	}

	duration := time.Since(startTime).Milliseconds()
	sendEvent(SnapshotEvent{
		Type:       "complete",
		Phase:      "complete",
		Message:    "Snapshot created successfully",
		TotalFiles: totalFiles,
		Duration:   duration,
	})
}

func handleSnapshotRestore(w http.ResponseWriter, r *http.Request) {
	var req SnapshotRestoreRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request"}`, http.StatusBadRequest)
		return
	}

	startTime := time.Now()

	// Download from presigned URL
	resp, err := http.Get(req.DownloadUrl)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"success": false, "error": err.Error()})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"success": false, "error": string(body)})
		return
	}

	// Clear target directory
	os.RemoveAll(req.VolumePath)
	os.MkdirAll(req.VolumePath, 0755)

	// Decompress and extract
	zr, err := zstd.NewReader(resp.Body)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"success": false, "error": err.Error()})
		return
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	filesRestored := 0

	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}

		target := filepath.Join(req.VolumePath, header.Name)

		// Prevent path traversal
		if !filepath.HasPrefix(target, filepath.Clean(req.VolumePath)+string(os.PathSeparator)) && target != filepath.Clean(req.VolumePath) {
			continue
		}

		switch header.Typeflag {
		case tar.TypeDir:
			os.MkdirAll(target, os.FileMode(header.Mode))
		case tar.TypeReg:
			os.MkdirAll(filepath.Dir(target), 0755)
			f, err := os.Create(target)
			if err != nil {
				continue
			}
			io.Copy(f, tr)
			f.Chmod(os.FileMode(header.Mode))
			f.Close()
			filesRestored++
		case tar.TypeSymlink:
			os.MkdirAll(filepath.Dir(target), 0755)
			os.Symlink(header.Linkname, target)
		}
	}

	duration := time.Since(startTime).Milliseconds()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"success":       true,
		"filesRestored": filesRestored,
		"duration":      duration,
	})
}
