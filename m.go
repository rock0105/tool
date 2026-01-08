package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	GroupName = "test-gid-verify10"
	Topic     = "test-aaaa"
	Endpoint  = "192.168.252.168:28081;192.168.252.169:28081"
	AccessKey = "sckj_devops"
	SecretKey = "12345678"
)

func main() {
	os.Setenv("mq.consoleAppender.enabled", "true")
	golang.ResetLogger()

	// route diagnostics
	routeCtx, routeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer routeCancel()

	endpointsList := strings.Split(Endpoint, ";")
	foundRoute := false

	for _, ep := range endpointsList {
		if foundRoute {
			break
		}
		parts := strings.Split(ep, ":")
		host := parts[0]

		fmt.Printf("Querying route from %s...\n", host)
		conn, err := grpc.DialContext(routeCtx, host+":"+parts[1], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Printf("Dial %s error: %v\n", host, err)
			continue
		}

		msClient := v2.NewMessagingServiceClient(conn)
		mdCtx := metadata.AppendToOutgoingContext(context.Background(), "accessKey", AccessKey, "accessSecret", SecretKey)

		addrs := []*v2.Address{}
		for _, e := range endpointsList {
			hp := strings.Split(e, ":")
			if len(hp) == 2 {
				port, _ := strconv.Atoi(hp[1])
				addrs = append(addrs, &v2.Address{Host: hp[0], Port: int32(port)})
			}
		}
		endpoints := &v2.Endpoints{Addresses: addrs}

		if resp, e := msClient.QueryRoute(mdCtx, &v2.QueryRouteRequest{Topic: &v2.Resource{Name: Topic}, Endpoints: endpoints}); e == nil {
			mqs := resp.GetMessageQueues()
			fmt.Printf("Route from %s: %d queues\n", host, len(mqs))
			if len(mqs) > 0 {
				foundRoute = true
				for i, mq := range mqs {
					b := ""
					if mq.GetBroker() != nil {
						b = mq.GetBroker().GetName()
					}
					fmt.Printf("Queue[%d]: broker=%s id=%d\n", i, b, mq.GetId())
				}
			}
		} else {
			fmt.Printf("QueryRoute from %s error: %v\n", host, e)
		}
		_ = conn.Close()
	}

	consumer, err := golang.NewSimpleConsumer(&golang.Config{
		Endpoint:      Endpoint,
		ConsumerGroup: GroupName,
		Credentials: &credentials.SessionCredentials{
			AccessKey:    AccessKey,
			AccessSecret: SecretKey,
		},
	},
		golang.WithSimpleSubscriptionExpressions(map[string]*golang.FilterExpression{
			Topic: golang.NewFilterExpression("*"),
		}),
		golang.WithSimpleAwaitDuration(5*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}

	if err := consumer.Start(); err != nil {
		log.Fatal(err)
	}
	defer consumer.GracefulStop()

	time.Sleep(300 * time.Millisecond)
	fmt.Println("Consumer started, draining with 16 concurrent routines...")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	// Shared state protected by mutex
	var mu sync.Mutex
	lastConsumeTime := time.Now()
	totalAck := 0
	bornHosts := map[string]struct{}{}
	ackCounts := map[string]int{}
	var maxBornTs time.Time

	// WaitGroup for workers
	var wg sync.WaitGroup
	workerCount := 16 // Increase to 16 for better coverage

	// Context for cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			// Panic recovery
			defer func() {
				if r := recover(); r != nil {
					fmt.Printf("[Worker %d] Panic: %v\n", workerID, r)
				}
			}()

			fmt.Printf("[Worker %d] Started\n", workerID)
			for {
				select {
				case <-stop:
					cancel() // Propagate stop to all workers
					return
				case <-ctx.Done():
					return
				default:
				}

				var ctxTimeout time.Duration
				var batch int32
				var invisible time.Duration

				// Use consistent params for draining
				ctxTimeout = 60 * time.Second
				_ = ctxTimeout // Suppress unused error
				batch = 64
				invisible = 120 * time.Second

				// Use context.TODO() to avoid deadline error (BAD_REQUEST)
				start := time.Now()
				msgs, err := consumer.Receive(context.TODO(), batch, invisible)
				duration := time.Since(start)
				// recvCancel()

				if err != nil || len(msgs) > 0 {
					// fmt.Printf("[Worker %d] Receive done. msgs=%d err=%v duration=%v\n", workerID, len(msgs), err, duration)
				}

				if err != nil {
					// Log all errors for debugging
					fmt.Printf("[Worker %d] Receive error: %v (took %v)\n", workerID, err, duration)

					// Sleep briefly on error to avoid tight loop if endpoint is down
					time.Sleep(500 * time.Millisecond)
				}

				mu.Lock()
				// Check exit conditions
				if len(msgs) == 0 {
					// Exit if no messages for a sustained period
					if time.Since(lastConsumeTime) > 60*time.Second {
						hosts := make([]string, 0, len(bornHosts))
						for h := range bornHosts {
							hosts = append(hosts, h)
						}
						ts := ""
						if !maxBornTs.IsZero() {
							ts = maxBornTs.Format(time.RFC3339)
						}
						fmt.Printf("[Worker %d] No messages for >60s. Drained. TotalAck=%d Hosts=%v LastBornTs=%s\n", workerID, totalAck, hosts, ts)
						cancel()
						mu.Unlock()
						return
					}
					mu.Unlock()
					continue
				}

				lastConsumeTime = time.Now() // Reset idle timer
				var lastBornHost string
				var lastBornTs time.Time

				for _, msg := range msgs {
					var tag string
					if msg.GetTag() != nil {
						tag = *msg.GetTag()
					}
					var born string
					if msg.GetBornHost() != nil {
						born = *msg.GetBornHost()
					}
					if born != "" {
						bornHosts[born] = struct{}{}
						ackCounts[born] = ackCounts[born] + 1
					}
					if msg.GetBornTimestamp() != nil {
						t := *msg.GetBornTimestamp()
						if t.After(lastBornTs) {
							lastBornTs = t
							lastBornHost = born
						}
						if t.After(maxBornTs) {
							maxBornTs = t
						}
					}
					fmt.Printf("[Worker %d] MessageId=%s Topic=%s Tag=%s Keys=%v BornHost=%s Body=%s\n", workerID, msg.GetMessageId(), msg.GetTopic(), tag, msg.GetKeys(), born, string(msg.GetBody()))

					// Ack synchronously to ensure no data loss on exit
					if err := consumer.Ack(context.Background(), msg); err != nil {
						fmt.Printf("[Worker %d] Ack error: %v\n", workerID, err)
					}
					totalAck++
				}

				// Stats output
				ts := ""
				if !lastBornTs.IsZero() {
					ts = lastBornTs.Format(time.RFC3339)
				}
				fmt.Printf("[Worker %d] Round summary: pulled=%d lastBornHost=%s lastBornTs=%s totalAck=%d\n", workerID, len(msgs), lastBornHost, ts, totalAck)
				if len(ackCounts) > 0 {
					fmt.Printf("Ack distribution: ")
					first := true
					for h, c := range ackCounts {
						if !first {
							fmt.Printf(", ")
						} else {
							first = false
						}
						fmt.Printf("%s=%d", h, c)
					}
					fmt.Println()
				}
				mu.Unlock()

				// Small sleep to prevent CPU spin if no messages but also no error
				time.Sleep(100 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	fmt.Println("All workers exited.")
}
