/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	Topic     = "test-aaaa"
	Endpoint  = "192.168.252.168:28081;192.168.252.169:28081"
	AccessKey = "sckj_devops"
	SecretKey = "12345678"
)

func main() {
	os.Setenv("mq.consoleAppender.enabled", "true")
	golang.ResetLogger()

	// Diagnostic: Query Route
	first := Endpoint
	if strings.Contains(Endpoint, ";") {
		parts := strings.Split(Endpoint, ";")
		first = parts[0]
	}

	// Prepare endpoints for query
	addrs := []*v2.Address{}
	for _, ep := range strings.Split(Endpoint, ";") {
		hostPort := strings.Split(ep, ":")
		if len(hostPort) == 2 {
			port, _ := strconv.Atoi(hostPort[1])
			addrs = append(addrs, &v2.Address{Host: hostPort[0], Port: int32(port)})
		}
	}
	endpoints := &v2.Endpoints{Addresses: addrs}

	conn, err := grpc.DialContext(context.Background(), first, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		msClient := v2.NewMessagingServiceClient(conn)
		mdCtx := metadata.AppendToOutgoingContext(context.Background(), "accessKey", AccessKey, "accessSecret", SecretKey)

		fmt.Println("Checking route in main.go...")
		if resp, e := msClient.QueryRoute(mdCtx, &v2.QueryRouteRequest{Topic: &v2.Resource{Name: Topic}, Endpoints: endpoints}); e == nil {
			mqs := resp.GetMessageQueues()
			fmt.Printf("Main Route: %d queues\n", len(mqs))
		} else {
			fmt.Printf("Main QueryRoute error: %v\n", e)
		}
		conn.Close()
	}

	// new producer instance
	producer, err := golang.NewProducer(&golang.Config{
		Endpoint: Endpoint,
		Credentials: &credentials.SessionCredentials{
			AccessKey:    AccessKey,
			AccessSecret: SecretKey,
		},
	},
		golang.WithTopics(Topic),
	)
	if err != nil {
		log.Fatal(err)
	}
	// start producer
	err = producer.Start()
	if err != nil {
		log.Fatal(err)
	}
	// gracefule stop producer
	defer producer.GracefulStop()

	produced := 0
	for i := 0; i < 20; i++ {
		// new a message
		msg := &golang.Message{
			Topic: Topic,
			Body:  []byte("this is a message : " + strconv.Itoa(i)),
		}
		// set keys and tag
		msg.SetKeys("a", "b")
		msg.SetTag("ab10")
		// send message in sync
		resp, err := producer.Send(context.TODO(), msg)
		if err != nil {
			log.Fatal(err)
		}
		for i := 0; i < len(resp); i++ {
			fmt.Printf("%#v\n", resp[i])
		}
		produced++
		// wait a moment
		time.Sleep(time.Millisecond * 10)
	}
	fmt.Printf("Produced %d messages\n", produced)

	// Check route again after sending
	conn, err = grpc.DialContext(context.Background(), first, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		msClient := v2.NewMessagingServiceClient(conn)
		mdCtx := metadata.AppendToOutgoingContext(context.Background(), "accessKey", AccessKey, "accessSecret", SecretKey)

		fmt.Println("Checking route in main.go (AFTER SEND)...")
		if resp, e := msClient.QueryRoute(mdCtx, &v2.QueryRouteRequest{Topic: &v2.Resource{Name: Topic}, Endpoints: endpoints}); e == nil {
			mqs := resp.GetMessageQueues()
			fmt.Printf("Main Route (After): %d queues\n", len(mqs))
			for i, mq := range mqs {
				b := ""
				if mq.GetBroker() != nil {
					b = mq.GetBroker().GetName()
				}
				fmt.Printf("Queue[%d]: broker=%s id=%d\n", i, b, mq.GetId())
			}
		} else {
			fmt.Printf("Main QueryRoute (After) error: %v\n", e)
		}
		conn.Close()
	}
}
