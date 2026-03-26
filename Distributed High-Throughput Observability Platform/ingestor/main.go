package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/segmentio/kafka-go"
)

type telemetryEvent struct {
	Ts       string `json:"ts"`
	Service  string `json:"service"`
	TraceID  string `json:"trace_id"`
	Payload  string `json:"payload"`
}

type parsedRow struct {
	ts      time.Time
	service string
	traceID string
	payload string
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func parseEvent(value []byte) parsedRow {
	if row, ok := tryParseJfrConfluentAvro(value); ok {
		return row
	}
	var ev telemetryEvent
	if err := json.Unmarshal(value, &ev); err != nil {
		return parsedRow{
			ts:      time.Now().UTC(),
			service: "unknown",
			traceID: "",
			payload: string(value),
		}
	}
	ts := time.Now().UTC()
	if ev.Ts != "" {
		if t, err := time.Parse(time.RFC3339Nano, ev.Ts); err == nil {
			ts = t.UTC()
		} else if t, err := time.Parse(time.RFC3339, ev.Ts); err == nil {
			ts = t.UTC()
		}
	}
	svc := ev.Service
	if svc == "" {
		svc = "unknown"
	}
	return parsedRow{ts: ts, service: svc, traceID: ev.TraceID, payload: ev.Payload}
}

func openClickHouse(addr string) (driver.Conn, error) {
	return clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{Database: "default"},
	})
}

func insertBatch(
	ctx context.Context,
	conn driver.Conn,
	db, table string,
	msgs []kafka.Message,
) error {
	if len(msgs) == 0 {
		return nil
	}
	query := fmt.Sprintf(
		"INSERT INTO %s.%s (ts, service, trace_id, payload)",
		db, table,
	)
	batch, err := conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}
	for i := range msgs {
		r := parseEvent(msgs[i].Value)
		if err := batch.Append(r.ts, r.service, r.traceID, r.payload); err != nil {
			return err
		}
	}
	return batch.Send()
}

func runConsumer(
	ctx context.Context,
	r *kafka.Reader,
	conn driver.Conn,
	db, table string,
	batchMax, intervalMS int,
) {
	batch := make([]kafka.Message, 0, batchMax)
	interval := time.Duration(intervalMS) * time.Millisecond
	lastFlush := time.Now()
	fetchWait := 50 * time.Millisecond

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		backoff := 200 * time.Millisecond
		for attempt := 0; ; attempt++ {
			cctx, ccancel := context.WithTimeout(ctx, 30*time.Second)
			err := insertBatch(cctx, conn, db, table, batch)
			ccancel()
			if err == nil {
				if cerr := r.CommitMessages(ctx, batch...); cerr != nil {
					log.Printf("kafka commit: %v", cerr)
				}
				batch = batch[:0]
				return nil
			}
			log.Printf("clickhouse insert (attempt %d): %v", attempt+1, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < 10*time.Second {
				backoff *= 2
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			_ = flush()
			return
		default:
		}

		if len(batch) >= batchMax {
			if err := flush(); err != nil {
				log.Printf("flush: %v", err)
				return
			}
			lastFlush = time.Now()
			continue
		}
		if len(batch) > 0 && time.Since(lastFlush) >= interval {
			if err := flush(); err != nil {
				log.Printf("flush: %v", err)
				return
			}
			lastFlush = time.Now()
			continue
		}

		fetchCtx, cancel := context.WithTimeout(ctx, fetchWait)
		m, err := r.FetchMessage(fetchCtx)
		cancel()
		if err == nil {
			batch = append(batch, m)
			continue
		}
		if errors.Is(err, context.DeadlineExceeded) {
			if len(batch) > 0 && time.Since(lastFlush) >= interval {
				if err := flush(); err != nil {
					log.Printf("flush: %v", err)
					return
				}
				lastFlush = time.Now()
			}
			continue
		}
		if errors.Is(err, context.Canceled) {
			_ = flush()
			return
		}
		log.Printf("kafka fetch: %v", err)
		time.Sleep(time.Second)
	}
}

func main() {
	brokers := strings.Split(getenv("KAFKA_BROKERS", "localhost:9092"), ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}
	topic := getenv("KAFKA_TOPIC", "telemetry_stream")
	group := getenv("KAFKA_GROUP", "ingestor-clickhouse")
	chAddr := getenv("CLICKHOUSE_ADDR", "localhost:9000")
	db := getenv("CLICKHOUSE_DB", "observability")
	table := getenv("CLICKHOUSE_TABLE", "telemetry_stream")
	batchMax := getenvInt("BATCH_MAX_RECORDS", 1000)
	intervalMS := getenvInt("BATCH_INTERVAL_MS", 500)
	httpAddr := getenv("HTTP_ADDR", ":8080")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		cancel()
	}()

	conn, err := openClickHouse(chAddr)
	if err != nil {
		log.Fatalf("clickhouse: %v", err)
	}
	defer conn.Close()
	if err := conn.Ping(ctx); err != nil {
		log.Fatalf("clickhouse ping: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  group,
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10 << 20,
	})
	defer r.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runConsumer(ctx, r, conn, db, table, batchMax, intervalMS)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	srv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		log.Printf("http listening on %s", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http: %v", err)
			cancel()
		}
	}()

	<-ctx.Done()
	shctx, shcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shcancel()
	_ = srv.Shutdown(shctx)
	wg.Wait()
}
