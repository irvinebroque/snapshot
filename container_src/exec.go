package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"sync"
	"time"
)

type ExecRequest struct {
	Command string `json:"command"`
	Cwd     string `json:"cwd,omitempty"`
	Timeout int    `json:"timeout,omitempty"` // milliseconds
}

type ExecEvent struct {
	Type     string `json:"type"` // stdout, stderr, complete, error
	Data     string `json:"data,omitempty"`
	ExitCode *int   `json:"exitCode,omitempty"`
}

func handleExec(w http.ResponseWriter, r *http.Request) {
	var req ExecRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request"}`, http.StatusBadRequest)
		return
	}

	// Set up SSE headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	// Create command
	cmd := exec.Command("sh", "-c", req.Command)
	if req.Cwd != "" {
		cmd.Dir = req.Cwd
	}

	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()

	sendEvent := func(event ExecEvent) {
		data, _ := json.Marshal(event)
		fmt.Fprintf(w, "data: %s\n\n", data)
		flusher.Flush()
	}

	if err := cmd.Start(); err != nil {
		sendEvent(ExecEvent{Type: "error", Data: err.Error()})
		return
	}

	// Stream output
	var wg sync.WaitGroup
	wg.Add(2)

	streamPipe := func(pipe io.ReadCloser, eventType string) {
		defer wg.Done()
		scanner := bufio.NewScanner(pipe)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			sendEvent(ExecEvent{Type: eventType, Data: scanner.Text() + "\n"})
		}
	}

	go streamPipe(stdout, "stdout")
	go streamPipe(stderr, "stderr")

	// Handle timeout
	done := make(chan error)
	go func() { done <- cmd.Wait() }()

	timeout := time.Duration(req.Timeout) * time.Millisecond
	if timeout == 0 {
		timeout = 5 * time.Minute
	}

	select {
	case err := <-done:
		wg.Wait()
		exitCode := 0
		if err != nil {
			if exitErr, ok := err.(*exec.ExitError); ok {
				exitCode = exitErr.ExitCode()
			} else {
				exitCode = 1
			}
		}
		sendEvent(ExecEvent{Type: "complete", ExitCode: &exitCode})
	case <-time.After(timeout):
		cmd.Process.Kill()
		wg.Wait()
		sendEvent(ExecEvent{Type: "error", Data: "command timed out"})
	}
}
