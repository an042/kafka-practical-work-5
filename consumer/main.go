package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

var opLabels = map[string]string{
	"c": "CREATE",
	"u": "UPDATE",
	"d": "DELETE",
	"r": "SNAPSHOT",
}

type debeziumEnvelope struct {
	Payload struct {
		Before map[string]any `json:"before"`
		After  map[string]any `json:"after"`
		Op     string         `json:"op"`
		Source struct {
			Table string `json:"table"`
			DB    string `json:"db"`
		} `json:"source"`
	} `json:"payload"`
}

func main() {
	broker := envOr("KAFKA_BROKER", "localhost:9094")
	groupID := envOr("GROUP_ID", "go-cdc-consumer")
	topics := []string{
		"dbserver1.public.users",
		"dbserver1.public.orders",
	}

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_6_0_0
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	cfg.Consumer.Return.Errors = true

	client, err := sarama.NewConsumerGroup([]string{broker}, groupID, cfg)
	if err != nil {
		log.Fatalf("Ошибка создания consumer group: %v", err)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	handler := &handler{}
	log.Printf("Подключение к %s, топики: %v\n", broker, topics)

	go func() {
		for err := range client.Errors() {
			log.Printf("[ERROR] %v", err)
		}
	}()

	for ctx.Err() == nil {
		if err := client.Consume(ctx, topics, handler); err != nil {
			log.Fatalf("Ошибка consume: %v", err)
		}
	}
	log.Println("Завершение работы.")
}

type handler struct{}

func (h *handler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *handler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *handler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		printEvent(msg)
		sess.MarkMessage(msg, "")
	}
	return nil
}

func printEvent(msg *sarama.ConsumerMessage) {
	// tombstone — Debezium посылает при DELETE
	if len(msg.Value) == 0 {
		fmt.Printf("⚰  [%s] TOMBSTONE  key=%s\n\n", msg.Topic, msg.Key)
		return
	}

	var env debeziumEnvelope
	if err := json.Unmarshal(msg.Value, &env); err != nil {
		log.Printf("Ошибка парсинга: %v — raw: %s", err, msg.Value)
		return
	}

	op := opLabels[env.Payload.Op]
	if op == "" {
		op = env.Payload.Op
	}

	fmt.Printf("── [%s] %s  table=%s\n", msg.Topic, op, env.Payload.Source.Table)
	if env.Payload.Before != nil {
		b, _ := json.Marshal(env.Payload.Before)
		fmt.Printf("   before: %s\n", b)
	}
	if env.Payload.After != nil {
		a, _ := json.Marshal(env.Payload.After)
		fmt.Printf("   after:  %s\n", a)
	}
	fmt.Println()
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
