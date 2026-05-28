package app

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.temporal.io/sdk/activity"
)

// ProcessPayment simulates a payment gateway call.
// ~40% chance of transient failure to demonstrate Temporal's automatic retry.
func ProcessPayment(ctx context.Context, orderID string, amount float64) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Processing payment", "orderID", orderID, "amount", amount)

	time.Sleep(3 * time.Second)

	if rand.Float64() < 0.4 {
		logger.Warn("Payment gateway timeout — will be retried automatically")
		return "", fmt.Errorf("payment gateway timeout for order %s", orderID)
	}

	confirmation := fmt.Sprintf("PAY-%s-%d", orderID, time.Now().UnixMilli())
	logger.Info("Payment successful", "confirmation", confirmation)
	return confirmation, nil
}

// ReserveInventory simulates checking warehouse stock and reserving items.
func ReserveInventory(ctx context.Context, item string, quantity int) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Reserving inventory", "item", item, "quantity", quantity)

	time.Sleep(2 * time.Second)

	reservation := fmt.Sprintf("RES-%s-%d", item, time.Now().UnixMilli())
	logger.Info("Inventory reserved", "reservation", reservation)
	return reservation, nil
}

// ShipOrder simulates creating a shipment with a carrier.
// ~30% chance of transient failure to demonstrate retries.
func ShipOrder(ctx context.Context, orderID string, customerID string) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Creating shipment", "orderID", orderID, "customerID", customerID)

	time.Sleep(4 * time.Second)

	if rand.Float64() < 0.3 {
		logger.Warn("Carrier API error — will be retried automatically")
		return "", fmt.Errorf("carrier API unavailable for order %s", orderID)
	}

	trackingID := fmt.Sprintf("TRACK-%d", time.Now().UnixMilli())
	logger.Info("Shipment created", "trackingID", trackingID)
	return trackingID, nil
}

// SendNotification simulates sending an email/SMS to the customer.
func SendNotification(ctx context.Context, customerID string, orderID string, trackingID string) error {
	logger := activity.GetLogger(ctx)
	logger.Info("Sending delivery notification",
		"customerID", customerID,
		"orderID", orderID,
		"trackingID", trackingID,
	)

	time.Sleep(1 * time.Second)

	logger.Info("Notification sent successfully")
	return nil
}
