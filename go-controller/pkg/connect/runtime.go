package connect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNotImplemented indicates a connector class or configuration has no
// built-in execution driver.
var ErrNotImplemented = errors.New("NOT_IMPLEMENTED")

// SinkWorker processes a batch of records for a sink connector task.
type SinkWorker interface {
	Write(ctx context.Context, records []Record) (int64, error)
	Close() error
}

// buildSinkWorker instantiates a real SinkWorker for supported connector
// classes, or returns an honest ErrNotImplemented / config error for external
// connectors without a configured driver.
func buildSinkWorker(class string, cfg map[string]string) (SinkWorker, error) {
	switch class {
	case "HttpWebhookSinkConnector":
		return newHTTPWebhookSink(cfg)
	case "FileArchivalSinkConnector", "S3ArchivalSinkConnector":
		return newFileArchivalSink(class, cfg)
	case "DatabaseCdcSourceConnector", "ElasticSearchSinkConnector":
		return nil, fmt.Errorf("%w: connector class %q has no built-in runtime driver; configure an external worker or use HttpWebhookSinkConnector / FileArchivalSinkConnector", ErrNotImplemented, class)
	default:
		return nil, fmt.Errorf("%w: unsupported connector class %q", ErrNotImplemented, class)
	}
}

// ---------------------------------------------------------------------------
// HttpWebhookSinkConnector
// ---------------------------------------------------------------------------

type httpWebhookSink struct {
	url          string
	method       string
	headers      map[string]string
	retries      int
	retryBackoff time.Duration
	client       *http.Client
}

type webhookRecordPayload struct {
	Topic     string            `json:"topic"`
	Partition uint32            `json:"partition"`
	Offset    uint64            `json:"offset"`
	Key       string            `json:"key,omitempty"`
	Payload   string            `json:"payload"`
	Timestamp time.Time         `json:"timestamp"`
	Headers   map[string]string `json:"headers,omitempty"`
}

func newHTTPWebhookSink(cfg map[string]string) (*httpWebhookSink, error) {
	targetURL := strings.TrimSpace(cfg["webhook.url"])
	if targetURL == "" {
		targetURL = strings.TrimSpace(cfg["http.url"])
	}
	if targetURL == "" {
		return nil, fmt.Errorf("%w: HttpWebhookSinkConnector requires 'webhook.url' (or 'http.url')", ErrInvalidConnector)
	}

	method := strings.ToUpper(strings.TrimSpace(cfg["http.method"]))
	if method == "" {
		method = strings.ToUpper(strings.TrimSpace(cfg["webhook.method"]))
	}
	if method == "" {
		method = http.MethodPost
	}

	timeoutMs := parseIntConfig(cfg, []string{"webhook.timeout.ms", "http.timeout.ms"}, 5000)
	if timeoutMs <= 0 {
		timeoutMs = 5000
	}

	retries := parseIntConfig(cfg, []string{"webhook.retries", "http.retries"}, 3)
	if retries < 0 {
		retries = 0
	}

	backoffMs := parseIntConfig(cfg, []string{"webhook.retry.backoff.ms", "http.retry.backoff.ms"}, 50)
	if backoffMs <= 0 {
		backoffMs = 50
	}

	headers := make(map[string]string)
	for k, v := range cfg {
		switch {
		case strings.HasPrefix(k, "webhook.headers."):
			name := strings.TrimPrefix(k, "webhook.headers.")
			if name != "" {
				headers[name] = v
			}
		case strings.HasPrefix(k, "http.headers."):
			name := strings.TrimPrefix(k, "http.headers.")
			if name != "" {
				headers[name] = v
			}
		}
	}

	return &httpWebhookSink{
		url:          targetURL,
		method:       method,
		headers:      headers,
		retries:      retries,
		retryBackoff: time.Duration(backoffMs) * time.Millisecond,
		client:       &http.Client{Timeout: time.Duration(timeoutMs) * time.Millisecond},
	}, nil
}

func (s *httpWebhookSink) Write(ctx context.Context, records []Record) (int64, error) {
	var totalBytes int64
	for _, rec := range records {
		body, err := json.Marshal(webhookRecordPayload{
			Topic:     rec.Topic,
			Partition: rec.Partition,
			Offset:    rec.Offset,
			Key:       rec.Key,
			Payload:   string(rec.Payload),
			Timestamp: rec.Timestamp,
			Headers:   rec.Headers,
		})
		if err != nil {
			return totalBytes, fmt.Errorf("marshal webhook record: %w", err)
		}

		if err := s.deliverWithRetry(ctx, body); err != nil {
			return totalBytes, err
		}
		totalBytes += int64(len(body))
	}
	return totalBytes, nil
}

func (s *httpWebhookSink) deliverWithRetry(ctx context.Context, body []byte) error {
	var lastErr error
	attempts := s.retries + 1
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, s.method, s.url, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("build webhook request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range s.headers {
			req.Header.Set(k, v)
		}

		resp, err := s.client.Do(req)
		if err == nil {
			respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			lastErr = fmt.Errorf("webhook %s %s returned HTTP %d: %s", s.method, s.url, resp.StatusCode, strings.TrimSpace(string(respBody)))
			// Do not retry 4xx client errors (except 429 Too Many Requests).
			if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				return lastErr
			}
		} else {
			lastErr = fmt.Errorf("webhook %s %s failed: %w", s.method, s.url, err)
		}

		if attempt+1 < attempts {
			timer := time.NewTimer(s.retryBackoff * time.Duration(attempt+1))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

func (s *httpWebhookSink) Close() error { return nil }

// ---------------------------------------------------------------------------
// FileArchivalSinkConnector / S3ArchivalSinkConnector (local dir or HTTP endpoint)
// ---------------------------------------------------------------------------

type fileArchivalSink struct {
	mu       sync.Mutex
	outputDir string
	endpoint string
	bucket   string
	client   *http.Client
}

func newFileArchivalSink(class string, cfg map[string]string) (*fileArchivalSink, error) {
	outputDir := strings.TrimSpace(cfg["output.dir"])
	endpoint := strings.TrimSpace(cfg["s3.endpoint"])
	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg["archive.url"])
	}
	bucket := strings.TrimSpace(cfg["s3.bucket"])

	if outputDir == "" && endpoint == "" {
		return nil, fmt.Errorf("%w: %s requires 'output.dir' (local JSONL archival) or 's3.endpoint'/'archive.url' (S3-compatible HTTP archival endpoint)", ErrNotImplemented, class)
	}
	if outputDir != "" {
		if err := os.MkdirAll(outputDir, 0o755); err != nil {
			return nil, fmt.Errorf("create output.dir %q: %w", outputDir, err)
		}
	}
	timeoutMs := parseIntConfig(cfg, []string{"s3.timeout.ms", "http.timeout.ms"}, 10000)
	if timeoutMs <= 0 {
		timeoutMs = 10000
	}
	return &fileArchivalSink{
		outputDir: outputDir,
		endpoint:  strings.TrimRight(endpoint, "/"),
		bucket:    bucket,
		client:    &http.Client{Timeout: time.Duration(timeoutMs) * time.Millisecond},
	}, nil
}

func (s *fileArchivalSink) Write(ctx context.Context, records []Record) (int64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	var buf bytes.Buffer
	for _, rec := range records {
		line, err := json.Marshal(webhookRecordPayload{
			Topic:     rec.Topic,
			Partition: rec.Partition,
			Offset:    rec.Offset,
			Key:       rec.Key,
			Payload:   string(rec.Payload),
			Timestamp: rec.Timestamp,
			Headers:   rec.Headers,
		})
		if err != nil {
			return 0, fmt.Errorf("marshal archive record: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}

	raw := buf.Bytes()
	if s.outputDir != "" {
		s.mu.Lock()
		defer s.mu.Unlock()
		safeTopic := strings.ReplaceAll(records[0].Topic, "/", "_")
		path := filepath.Join(s.outputDir, fmt.Sprintf("%s-p%d.jsonl", safeTopic, records[0].Partition))
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return 0, fmt.Errorf("open archive file %q: %w", path, err)
		}
		n, wErr := f.Write(raw)
		cErr := f.Close()
		if wErr != nil {
			return int64(n), fmt.Errorf("write archive file %q: %w", path, wErr)
		}
		if cErr != nil {
			return int64(n), fmt.Errorf("close archive file %q: %w", path, cErr)
		}
		return int64(n), nil
	}

	// HTTP / S3-compatible endpoint upload
	target := s.endpoint
	if s.bucket != "" {
		target = fmt.Sprintf("%s/%s/%s/p%d-%d.jsonl", s.endpoint, s.bucket, records[0].Topic, records[0].Partition, records[0].Offset)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(raw))
	if err != nil {
		return 0, fmt.Errorf("build archival PUT request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("archival PUT %s failed: %w", target, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return 0, fmt.Errorf("archival PUT %s returned HTTP %d: %s", target, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	return int64(len(raw)), nil
}

func (s *fileArchivalSink) Close() error { return nil }

// ---------------------------------------------------------------------------
// TaskWorker & Connector Runner
// ---------------------------------------------------------------------------

type taskRunner struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (tr *taskRunner) stop() {
	if tr == nil {
		return
	}
	tr.cancel()
	<-tr.done
}

func parseIntConfig(cfg map[string]string, keys []string, def int) int {
	for _, k := range keys {
		if raw, ok := cfg[k]; ok && strings.TrimSpace(raw) != "" {
			if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
				return n
			}
		}
	}
	return def
}

// startTasksLocked spawns background TaskWorker goroutines for a connector.
// Caller must hold cm.mu.
func (cm *ConnectorManager) startTasksLocked(c *Connector) {
	if cm.recordSource == nil {
		return
	}

	// Stop any existing runners for this connector first.
	oldRunners := cm.detachRunnersLocked(c.Name)
	if len(oldRunners) > 0 {
		cm.mu.Unlock()
		for _, r := range oldRunners {
			r.stop()
		}
		cm.mu.Lock()
		// Re-verify connector still exists and wants to run.
		cur, ok := cm.connectors[c.Name]
		if !ok || cur.State != StateRunning {
			return
		}
		c = cur
	}

	worker, err := buildSinkWorker(c.Class, c.Config)
	if err != nil {
		c.State = StateFailed
		c.LastError = err.Error()
		for i := range c.Tasks {
			c.Tasks[i].State = StateFailed
			c.Tasks[i].Trace = err.Error()
		}
		return
	}
	_ = worker.Close()

	c.LastError = ""
	if cm.runners[c.Name] == nil {
		cm.runners[c.Name] = make(map[int]*taskRunner)
	}
	if cm.offsets[c.Name] == nil {
		cm.offsets[c.Name] = make(map[string]uint64)
	}

	for i := range c.Tasks {
		taskID := c.Tasks[i].ID
		c.Tasks[i].State = StateRunning
		c.Tasks[i].Trace = ""
		cm.spawnSingleTaskLocked(c, taskID)
	}
}

func (cm *ConnectorManager) spawnSingleTaskLocked(c *Connector, taskID int) {
	if cm.recordSource == nil {
		return
	}
	worker, err := buildSinkWorker(c.Class, c.Config)
	if err != nil {
		c.State = StateFailed
		c.LastError = err.Error()
		for i := range c.Tasks {
			if c.Tasks[i].ID == taskID {
				c.Tasks[i].State = StateFailed
				c.Tasks[i].Trace = err.Error()
			}
		}
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	tr := &taskRunner{cancel: cancel, done: done}
	if cm.runners[c.Name] == nil {
		cm.runners[c.Name] = make(map[int]*taskRunner)
	}
	cm.runners[c.Name][taskID] = tr

	connName := c.Name
	topics := append([]string(nil), c.Topics...)
	tasksCount := c.TasksCount
	if tasksCount <= 0 {
		tasksCount = 1
	}
	batchSize := parseIntConfig(c.Config, []string{"batch.size", "flush.size"}, 100)
	if batchSize <= 0 {
		batchSize = 100
	}
	pollInterval := cm.pollInterval
	if pollInterval <= 0 {
		pollInterval = 100 * time.Millisecond
	}
	source := cm.recordSource

	go func() {
		defer close(done)
		defer worker.Close()
		cm.runTaskLoop(ctx, connName, taskID, tasksCount, topics, batchSize, pollInterval, source, worker)
	}()
}

func (cm *ConnectorManager) runTaskLoop(
	ctx context.Context,
	connName string,
	taskID int,
	tasksCount int,
	topics []string,
	batchSize int,
	pollInterval time.Duration,
	source RecordSource,
	worker SinkWorker,
) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		processedAny := false
		for _, topic := range topics {
			if ctx.Err() != nil {
				return
			}
			partitions, err := source.Partitions(ctx, topic)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				continue
			}
			for _, p := range partitions {
				if int(p)%tasksCount != taskID {
					continue
				}
				if ctx.Err() != nil {
					return
				}
				offsetKey := fmt.Sprintf("%s:%d", topic, p)
				curOffset := cm.getOffset(connName, offsetKey)

				records, nextOffset, err := source.Fetch(ctx, topic, p, curOffset, batchSize)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					continue
				}
				if len(records) == 0 {
					continue
				}

				bytesWritten, err := worker.Write(ctx, records)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					cm.markTaskFailed(connName, taskID, err)
					return
				}

				cm.recordProgress(connName, offsetKey, nextOffset, int64(len(records)), bytesWritten)
				processedAny = true
			}
		}

		if processedAny {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (cm *ConnectorManager) getOffset(connName, key string) uint64 {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	if m, ok := cm.offsets[connName]; ok {
		return m[key]
	}
	return 0
}

func (cm *ConnectorManager) recordProgress(connName, offsetKey string, nextOffset uint64, recordsDelta, bytesDelta int64) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.offsets[connName] == nil {
		cm.offsets[connName] = make(map[string]uint64)
	}
	cm.offsets[connName][offsetKey] = nextOffset
	if c, ok := cm.connectors[connName]; ok {
		c.RecordsProcessed += recordsDelta
		c.BytesTransferred += bytesDelta
	}
}

func (cm *ConnectorManager) markTaskFailed(connName string, taskID int, err error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	c, ok := cm.connectors[connName]
	if !ok {
		return
	}
	c.State = StateFailed
	c.LastError = err.Error()
	for i := range c.Tasks {
		if c.Tasks[i].ID == taskID {
			c.Tasks[i].State = StateFailed
			c.Tasks[i].Trace = err.Error()
		}
	}
}

// detachRunnersLocked removes and returns all active runners for a connector.
// Caller must hold cm.mu and call r.stop() after unlocking cm.mu.
func (cm *ConnectorManager) detachRunnersLocked(name string) []*taskRunner {
	m, ok := cm.runners[name]
	if !ok || len(m) == 0 {
		return nil
	}
	out := make([]*taskRunner, 0, len(m))
	for _, r := range m {
		out = append(out, r)
	}
	delete(cm.runners, name)
	return out
}

func stopRunners(runners []*taskRunner) {
	for _, r := range runners {
		r.stop()
	}
}
