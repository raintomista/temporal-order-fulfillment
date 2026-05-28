package main

import (
	"log"

	app "temporal-order-fulfillment"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	c, err := client.Dial(client.Options{
		HostPort: "127.0.0.1:7233",
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	w := worker.New(c, "order-fulfillment", worker.Options{})

	w.RegisterWorkflow(app.OrderFulfillmentWorkflow)
	w.RegisterActivity(app.ProcessPayment)
	w.RegisterActivity(app.ReserveInventory)
	w.RegisterActivity(app.ShipOrder)
	w.RegisterActivity(app.SendNotification)

	log.Println("Worker started, listening on task queue: order-fulfillment")
	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("Unable to start worker:", err)
	}
}
