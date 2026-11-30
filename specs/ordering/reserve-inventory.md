# Feature: Reserve inventory for an order

> Example spec. In spec-driven development this file is written and reviewed
> **before** the code, and the acceptance criteria below become the tests.

## Intent

When an order is created, stock must be held for that customer before payment is attempted — otherwise two concurrent orders can both be confirmed for the same physical units. This spec defines how inventory is reserved, what happens when it cannot be, and the event that reports the outcome.

## Actors

| Actor | Role |
|---|---|
| Ordering service | Requests the reservation. |
| Inventory service | Owns stock. Executes or rejects the reservation. |
| Payment service | Consumes the reservation outcome. |
| Notification service | Consumes the outcome to inform the customer. |

## Preconditions

- An `OrderCreated` event has been received.
- The order has at least one line, and every line has a positive quantity.

## Behaviour

1. A reservation request is created for the order, containing every order line with its quantity.
2. The inventory service attempts to reserve stock for **all** lines.
3. If every line can be satisfied, the reservation is confirmed and `InventoryReserved` is published.
4. If **any** line cannot be satisfied, the entire reservation is rejected and `InventoryRejected` is published. Partial reservations are not allowed.
5. A reservation for an order that already has a confirmed reservation is idempotent and returns the existing reservation without reserving again.
6. A reservation request for an order that does not exist is rejected.

## Invariants

- **Stock never goes negative.** A line is reserved only if sufficient stock is available at the moment of reservation.
- **Reservations are all-or-nothing.** Either every line of the order is reserved, or none is. There is no partially reserved state.
- **One active reservation per order.** A confirmed reservation is unique by order id.
- **A reservation is never silently dropped.** Every request receives exactly one outcome event — confirmed or rejected.

## Events

### `InventoryReserved`

```json
{
  "orderId": "guid",
  "reservationId": "guid",
  "customerId": "guid",
  "reservedOn": "datetime"
}
```

### `InventoryRejected`

```json
{
  "orderId": "guid",
  "customerId": "guid",
  "rejectedOn": "datetime",
  "reason": "insufficient_stock | order_not_found",
  "unavailableSkus": ["string"]
}
```

`unavailableSkus` lists the SKUs that could not be satisfied. It is empty for `order_not_found`.

## Acceptance criteria

```gherkin
Given stock of 10 units exists for SKU-1
When a reservation for 3 units of SKU-1 is requested
Then the reservation is confirmed
And 7 units remain available for SKU-1
And an InventoryReserved event is published

Given stock of 2 units exists for SKU-1
And stock of 50 units exists for SKU-2
When a reservation for 5 units of SKU-1 and 1 unit of SKU-2 is requested
Then the reservation is rejected
And 2 units remain available for SKU-1
And 50 units remain available for SKU-2
And an InventoryRejected event is published with unavailableSkus containing SKU-1
And no partial reservation exists

Given a confirmed reservation exists for order O
When a reservation for order O is requested again
Then the existing reservation is returned
And stock is not reserved a second time

Given an order that does not exist
When a reservation is requested for it
Then the reservation is rejected with reason order_not_found
And no stock is reserved
```

## Non-goals

- **Payment.** Payment authorization is a separate saga step and a separate spec.
- **Reservation expiry and release.** Timeouts, expiry and release of a held reservation are out of scope here.
- **Shipping and fulfilment.** Not part of this flow.
