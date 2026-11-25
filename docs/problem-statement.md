# Đặt vấn đề: Dual-write giữa Ordering và Inventory

> Tài liệu này chỉ mô tả **vấn đề** cần giải quyết. Lời giải (Transactional Outbox) sẽ được tự cài đặt dựa trên các yêu cầu ở đây.

## 1. Bối cảnh

Hệ thống có 2 service viết bằng **Go**, chạy bằng **Docker Compose**, mỗi service sở hữu **database riêng** (database-per-service):

| Service | Database | Trách nhiệm |
|---|---|---|
| `ordering-api` | `orderingdb` | Nhận và quản lý đơn hàng (`Order`) |
| `inventory-api` | `inventorydb` | Quản lý tồn kho (`Product.AvailableQuantity` / `ReservedQuantity`) |

Hai service giao tiếp **bất đồng bộ** qua **RabbitMQ**. Service này không được đọc/ghi trực tiếp vào database của service kia.

## 2. Nghiệp vụ cần hỗ trợ

Khi khách đặt hàng:

1. `POST /api/orders` → Ordering tạo `Order` (`Pending`) và lưu vào `orderingdb`.
2. Ordering phát sự kiện `order_placed` (`order_id`, `product_id`, `quantity`, `placed_at`) lên RabbitMQ.
3. Inventory nhận sự kiện và gọi `Product.Reserve(qty)` để giữ hàng.

```mermaid
sequenceDiagram
    participant C as Client
    participant O as ordering-api
    participant ODB as orderingdb
    participant MQ as RabbitMQ
    participant I as inventory-api
    participant IDB as inventorydb

    C->>O: POST /api/orders
    O->>ODB: INSERT Order (Pending)
    O->>MQ: publish order_placed
    O-->>C: 201 Created
    MQ->>I: deliver order_placed
    I->>IDB: Product.Reserve(qty)
```

**Bất biến nghiệp vụ (invariant):**

> Một đơn hàng đã được lưu thì **chắc chắn** sẽ có đúng một sự kiện `order_placed` tới được Inventory (sớm hay muộn). Và chỉ đơn hàng đã được lưu mới phát ra sự kiện.

## 3. Vấn đề cốt lõi: Dual write

Ở bước 1 và 2, Ordering ghi vào **hai hệ thống khác nhau** (PostgreSQL và RabbitMQ) không dùng chung transaction.

### Cách A: Commit DB trước, publish sau (code hiện tại trong `internal/ordering/handler.go`)

```go
if err := h.store.Create(ctx, o); err != nil { // (1) commit thành công
    return err
}
err := h.publishOrderPlaced(r, o)              // (2) có thể thất bại / không bao giờ chạy
```

- Container bị kill hoặc RabbitMQ down giữa (1) và (2) → đơn đã lưu nhưng **mất sự kiện**, hàng không được giữ (nguy cơ oversell).

### Cách B: Publish trước, commit DB sau
- DB lỗi hoặc crash sau khi publish → **sự kiện ma** (ghost event), Inventory giữ hàng cho đơn không tồn tại.

### Cách C: Publish bên trong DB transaction
- RabbitMQ không rollback theo PostgreSQL; ngoài ra giữ DB transaction lâu trong lúc chờ network.

### Cách D: Distributed transaction (2PC / XA)
- RabbitMQ không hỗ trợ 2PC với PostgreSQL; tăng coupling và giảm availability.

### Cách E: Retry trong request
- Mất hết nếu process crash vì retry nằm trong RAM.

## 4. Các kịch bản lỗi cần xử lý được

| # | Kịch bản | Kỳ vọng sau khi giải quyết |
|---|---|---|
| S1 | `docker compose stop rabbitmq`, client vẫn đặt hàng | `POST /api/orders` **vẫn trả 201**. Khi `docker compose start rabbitmq`, sự kiện được gửi đi và Inventory giữ hàng |
| S2 | `docker compose kill ordering-api` ngay sau khi commit Order | Khởi động lại, sự kiện vẫn được gửi đi, **không mất** |
| S3 | Commit Order thất bại (validation / lỗi DB / rollback) | **Không có** sự kiện nào được phát ra |
| S4 | Publish thành công nhưng crash trước khi đánh dấu "đã gửi" | Sự kiện có thể gửi **lặp** (duplicate). Inventory phải chịu được |
| S5 | Chạy nhiều instance `ordering-api` cùng lúc | Không tranh nhau gửi trùng hàng loạt |
| S6 | Nhiều đơn được đặt liên tiếp | Kiểm soát/giải thích được **thứ tự** xử lý |

## 5. Yêu cầu

- **F1:** Lưu `Order` và ghi nhận ý định phát sự kiện phải **nguyên tử** (cùng commit hoặc cùng rollback).
- **F2:** Publish lên RabbitMQ **bất đồng bộ**, tách khỏi HTTP request.
- **F3:** Sự kiện chưa gửi được phải **retry bền vững qua restart**.
- **F4:** Inventory consume sự kiện và gọi `Product.Reserve(...)`.
- **NF1:** Delivery guarantee tối thiểu **at-least-once**.
- **NF2:** RabbitMQ down **không** làm hỏng `POST /api/orders`.
- **NF3:** Consumer **idempotent** (nhận trùng chỉ `Reserve` 1 lần — Inbox pattern).
- **NF4:** DB transaction của request đặt hàng không phụ thuộc network tới broker.

## 6. Ràng buộc

- Chỉ dùng hạ tầng đã có: **PostgreSQL** (`pgx/v5`) và **RabbitMQ** (`amqp091-go`).
- Tự cài đặt từ đầu, **không** dùng thư viện Outbox có sẵn.
- Không dùng distributed transaction.

## 7. Điểm chạm trong code hiện tại

- [handler.go](../internal/ordering/handler.go): `POST /api/orders` đang làm naive dual-write và có `TODO` cho Outbox.
- [order.go](../internal/ordering/order.go): `NewOrder(...)`, nơi khởi tạo đơn hàng.
- [consumer.go](../internal/inventory/consumer.go): consumer hiện tại chưa có Inbox để chống xử lý trùng.
- [product.go](../internal/inventory/product.go) & [store.go](../internal/inventory/store.go): `Product.Reserve(...)` có optimistic concurrency (`xmin`).
