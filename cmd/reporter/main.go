// Package main implements the async event reporter.
// It consumes bid/impression/click events from Kafka and writes them to ClickHouse.
// Batching and async I/O decouple event recording from the hot bid path.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/open-adx/adx/internal/config"
	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// BidEvent represents a bid event for reporting.
type BidEvent struct {
	EventType    string    `json:"event_type"` // "bid", "win", "impression", "click", "conversion"
	RequestID    string    `json:"request_id"`
	CampaignID   string    `json:"campaign_id"`
	AdvertiserID string    `json:"advertiser_id"`
	BidPrice     float64   `json:"bid_price_cpm"`
	ClearPrice   float64   `json:"clear_price_cpm"`
	UserID       string    `json:"user_id"`
	Country      string    `json:"country"`
	DeviceType   int       `json:"device_type"`
	Timestamp    time.Time `json:"ts"`
}

func main() {
	cfg := config.Load()
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	ctx, cancel := context.WithCancel(context.Background())

	r := &Reporter{
		cfg:    cfg,
		logger: logger,
	}

	go r.consumeBidEvents(ctx)
	go r.consumeImpressionEvents(ctx)
	go r.consumeClickEvents(ctx)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down reporter")
	cancel()
}

// Reporter consumes event streams and writes to the analytics store.
type Reporter struct {
	cfg    *config.Config
	logger *zap.Logger
}

func (r *Reporter) consumeBidEvents(ctx context.Context) {
	reader := r.newReader(r.cfg.Kafka.BidEventsTopic, "reporter-bid")
	defer reader.Close()
	r.consume(ctx, reader, "bid")
}

func (r *Reporter) consumeImpressionEvents(ctx context.Context) {
	reader := r.newReader(r.cfg.Kafka.ImpressionTopic, "reporter-impression")
	defer reader.Close()
	r.consume(ctx, reader, "impression")
}

func (r *Reporter) consumeClickEvents(ctx context.Context) {
	reader := r.newReader(r.cfg.Kafka.ClickTopic, "reporter-click")
	defer reader.Close()
	r.consume(ctx, reader, "click")
}

func (r *Reporter) consume(ctx context.Context, reader *kafka.Reader, eventType string) {
	batch := make([]BidEvent, 0, r.cfg.Kafka.BatchSize)
	flushInterval := time.Duration(r.cfg.Kafka.BatchTimeoutMs) * time.Millisecond
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := r.writeBatch(batch); err != nil {
			r.logger.Error("failed to write batch",
				zap.String("event_type", eventType),
				zap.Error(err),
			)
		}
		batch = batch[:0]
	}

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case <-ticker.C:
			flush()
		default:
			msg, err := reader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.logger.Warn("kafka read error",
					zap.String("event_type", eventType),
					zap.Error(err),
				)
				time.Sleep(100 * time.Millisecond)
				continue
			}

			var event BidEvent
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				r.logger.Warn("failed to unmarshal event", zap.Error(err))
				continue
			}

			batch = append(batch, event)
			if len(batch) >= r.cfg.Kafka.BatchSize {
				flush()
			}
		}
	}
}

// writeBatch writes a batch of events to ClickHouse.
// In production this uses the ClickHouse native protocol for bulk inserts.
func (r *Reporter) writeBatch(events []BidEvent) error {
	// Stub: in production, use clickhouse-go driver with batch INSERT.
	r.logger.Info("writing batch to ClickHouse", zap.Int("count", len(events)))
	return nil
}

func (r *Reporter) newReader(topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        r.cfg.Kafka.Brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10 * 1024,       // 10KB
		MaxBytes:       10 * 1024 * 1024, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
}

// KafkaProducer publishes bid events to Kafka from the bidder hot path.
// Uses async batch publishing for minimal latency impact.
type KafkaProducer struct {
	writer *kafka.Writer
	logger *zap.Logger
}

// NewKafkaProducer creates a new async Kafka producer.
func NewKafkaProducer(brokers []string, topic string, logger *zap.Logger) *KafkaProducer {
	return &KafkaProducer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			BatchSize:    1000,
			BatchTimeout: 5 * time.Millisecond,
			Async:        true, // Non-blocking: fire-and-forget on the hot path.
			Compression:  kafka.Snappy,
		},
		logger: logger,
	}
}

// PublishBidEvent publishes a bid event asynchronously.
// Never blocks the calling goroutine.
func (p *KafkaProducer) PublishBidEvent(event *BidEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		return
	}
	p.writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.CampaignID),
		Value: data,
		Time:  event.Timestamp,
	})
}

// Close flushes and closes the Kafka writer.
func (p *KafkaProducer) Close() error {
	return p.writer.Close()
}

// Ensure unused import compiles.
var _ = fmt.Sprintf
