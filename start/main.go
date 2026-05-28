package main

import (
	"context"
	"fmt"
	"log"
	"os"

	app "temporal-order-fulfillment"

	"go.temporal.io/sdk/client"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatalln("Usage: go run start/main.go <order-number>")
	}
	var orderNum int
	fmt.Sscanf(os.Args[1], "%d", &orderNum)

	c, err := client.NewLazyClient(client.Options{
		HostPort: "127.0.0.1:7233",
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	order := app.OrderInput{
		OrderID:    fmt.Sprintf("ORD-%05d", orderNum),
		CustomerID: "CUST-42",
		Item:       "mechanical-keyboard",
		Quantity:   1,
		Amount:     149.99,
	}

	options := client.StartWorkflowOptions{
		ID:        "order-" + order.OrderID,
		TaskQueue: "order-fulfillment",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, app.OrderFulfillmentWorkflow, order)
	if err != nil {
		log.Fatalln("Unable to start workflow:", err)
	}

	log.Printf("Started workflow: WorkflowID=%s RunID=%s\n", we.GetID(), we.GetRunID())
	log.Println("Open http://localhost:8233 to observe the workflow in the Temporal UI")
	log.Println("Waiting for workflow to complete...")

	var result app.OrderResult
	err = we.Get(context.Background(), &result)
	if err != nil {
		log.Fatalln("Workflow failed:", err)
	}

	log.Printf("Order complete! Status=%s TrackingID=%s\n", result.Status, result.TrackingID)
}
