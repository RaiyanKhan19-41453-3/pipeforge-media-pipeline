package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/kafka"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	brokers := kafka.Brokers("kafka:9092")
	topics := append(events.AllTopics(), "pipeforge.doctor")
	if err := kafka.EnsureTopics(ctx, brokers, topics, 3); err != nil {
		fmt.Println("FAIL create topics:", err)
		os.Exit(1)
	}
	fmt.Printf("OK created %d topics on %v\n", len(topics), brokers)

	w := kafka.NewWriter(brokers)
	defer w.Close()
	payload := map[string]string{"hello": "pipeforge", "run": uuid.NewString()}
	if err := kafka.Publish(ctx, w, "pipeforge.doctor", "doctor", payload); err != nil {
		fmt.Println("FAIL produce:", err)
		os.Exit(1)
	}
	fmt.Println("OK produced one message")

	r := kafka.NewReader(brokers, "pipeforge.doctor", "doctor-"+uuid.NewString())
	defer r.Close()
	m, err := r.FetchMessage(ctx)
	if err != nil {
		fmt.Println("FAIL consume:", err)
		os.Exit(1)
	}
	if !strings.Contains(string(m.Value), "pipeforge") {
		fmt.Println("FAIL message content:", string(m.Value))
		os.Exit(1)
	}
	if err := r.CommitMessages(ctx, m); err != nil {
		fmt.Println("FAIL commit:", err)
		os.Exit(1)
	}
	fmt.Println("OK consumed and committed one message")
	fmt.Println("DOCTOR PASSED")
}
