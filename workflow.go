package app

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type OrderInput struct {
	OrderID    string
	CustomerID string
	Item       string
	Quantity   int
	Amount     float64
}

type OrderResult struct {
	OrderID    string
	Status     string
	TrackingID string
}

func OrderFulfillmentWorkflow(ctx workflow.Context, order OrderInput) (OrderResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting order fulfillment", "orderID", order.OrderID, "item", order.Item)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    5,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	// Step 1: Process Payment
	logger.Info("Step 1: Processing payment...")
	var paymentConfirmation string
	err := workflow.ExecuteActivity(ctx, ProcessPayment, order.OrderID, order.Amount).Get(ctx, &paymentConfirmation)
	if err != nil {
		return OrderResult{}, fmt.Errorf("payment failed: %w", err)
	}
	logger.Info("Payment confirmed", "confirmation", paymentConfirmation)

	// Step 2: Reserve Inventory
	logger.Info("Step 2: Reserving inventory...")
	var inventoryReservation string
	err = workflow.ExecuteActivity(ctx, ReserveInventory, order.Item, order.Quantity).Get(ctx, &inventoryReservation)
	if err != nil {
		return OrderResult{}, fmt.Errorf("inventory reservation failed: %w", err)
	}
	logger.Info("Inventory reserved", "reservation", inventoryReservation)

	// Step 3: Ship Order
	logger.Info("Step 3: Shipping order...")
	var trackingID string
	err = workflow.ExecuteActivity(ctx, ShipOrder, order.OrderID, order.CustomerID).Get(ctx, &trackingID)
	if err != nil {
		return OrderResult{}, fmt.Errorf("shipping failed: %w", err)
	}
	logger.Info("Order shipped", "trackingID", trackingID)

	// Step 4: Wait for delivery (simulates a long-running wait period).
	// In production this could be days — Temporal handles this durably without
	// holding any resources while sleeping.
	logger.Info("Step 4: Waiting for delivery...")
	err = workflow.Sleep(ctx, 20*time.Second)
	if err != nil {
		return OrderResult{}, err
	}

	// Step 5: Send delivery confirmation
	logger.Info("Step 5: Sending delivery confirmation...")
	err = workflow.ExecuteActivity(ctx, SendNotification, order.CustomerID, order.OrderID, trackingID).Get(ctx, nil)
	if err != nil {
		return OrderResult{}, fmt.Errorf("notification failed: %w", err)
	}

	result := OrderResult{
		OrderID:    order.OrderID,
		Status:     "delivered",
		TrackingID: trackingID,
	}
	logger.Info("Order fulfillment complete!", "result", result)
	return result, nil
}
