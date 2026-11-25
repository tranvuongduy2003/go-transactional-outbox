# Lời giải dẫn dắt: Từ dual-write đến Transactional Outbox hoàn chỉnh

> Đọc [problem-statement.md](./problem-statement.md) trước.
>
> **Cách dùng tài liệu này:** mỗi bước là **một vấn đề nhỏ**. Ở mỗi bước:
> 1. Đọc **🧩 Vấn đề** và tự trả lời **🤔 Câu hỏi gợi mở**. Hãy dành vài phút suy nghĩ hoặc vẽ ra giấy.
> 2. Bí thì mở **💡 Gợi ý**.
> 3. Đã có hướng thì mở **✅ Lời giải** để so sánh, rồi tự code.
> 4. Chạy **🧪 Kiểm chứng**.
> 5. Đọc **⚠️ Vấn đề mới**. Đó chính là lý do có bước tiếp theo.
>
> Đừng mở lời giải khi chưa tự trả lời câu hỏi. Giá trị nằm ở quá trình nghĩ.

## Bản đồ hành trình

```mermaid
flowchart TD
    S0["Bước 0: Gọi tên vấn đề"] --> S1["Bước 1: Biến 2 lần ghi thành 1"]
    S1 --> S2["Bước 2: Ai gửi message đi?"]
    S2 --> S3["Bước 3: Gửi 'thành công' có thật không?"]
    S3 --> S4["Bước 4: Nhận trùng thì sao?"]
    S4 --> S5["Bước 5: Nhiều instance cùng gửi"]
    S5 --> S6["Bước 6: Message độc / lỗi mãi"]
    S6 --> S7["Bước 7: Thứ tự message"]
    S7 --> S8["Bước 8: Độ trễ và tải của polling"]
    S8 --> S9["Bước 9: Không để dev quên ghi outbox"]
    S9 --> S10["Bước 10: Quan sát và dọn dẹp"]
    S10 --> DONE["Transactional Outbox hoàn chỉnh"]
```

| Bước | Giải quyết kịch bản |
|---|---|
| 1 | S3 (commit lỗi thì không có sự kiện) |
| 2 | S1, S2 (broker chết, process chết) |
| 3 | Mất message "âm thầm" |
| 4 | S4 (duplicate) |
| 5 | S5 (nhiều instance) |
| 6 | Poison message, lỗi kéo dài |
| 7 | S6 (thứ tự) |
| 8–10 | Chất lượng vận hành: độ trễ, tính đúng đắn, quan sát & dọn dẹp |

---

## Bước 0: Gọi tên vấn đề cho chính xác

### 🧩 Vấn đề
Trong `POST /api/orders` ([handler.go](../internal/ordering/handler.go)), ta cần **ghi vào 2 nơi**: PostgreSQL (`ordering.orders`) và RabbitMQ (`order_placed`). Mọi cách sắp xếp thứ tự đều hỏng (xem mục 3 của problem statement).

### 🤔 Câu hỏi gợi mở
1. Vì sao **thứ tự** ghi không cứu được ta? Điểm chung của mọi cách thất bại là gì?
2. Ta muốn tính chất gì của database có ở cả hai lần ghi?
3. Trong hệ thống hiện tại, **cái gì** đã có sẵn tính chất đó?

<details>
<summary>💡 Gợi ý</summary>

Hãy nghĩ tới chữ **A** trong ACID. Sau đó tự hỏi: có bao nhiêu "hệ thống" tham gia một transaction (`pgx.Tx`) của PostgreSQL?

</details>

<details>
<summary>✅ Lời giải</summary>

- Điểm chung: luôn có **một khoảng hở** giữa 2 lần ghi. Crash rơi đúng vào khoảng hở đó thì hệ thống ở trạng thái nửa vời.
- Ta muốn **atomicity**: cả hai cùng xảy ra hoặc cùng không xảy ra.
- Thứ duy nhất có atomicity là **một transaction của một database**. RabbitMQ đứng ngoài transaction đó.

**Kết luận then chốt:** Ta không làm được 2 hệ thống nguyên tử với nhau. Vậy hãy **đổi bài toán**: làm sao để chỉ phải **ghi vào 1 hệ thống**?

> 🧠 *Kỹ năng giải quyết vấn đề #1:* Khi một yêu cầu không thể thỏa mãn trực tiếp, hãy **biến đổi bài toán** về dạng mà công cụ sẵn có giải được.

</details>

---

## Bước 1: Biến 2 lần ghi thành 1 lần ghi

### 🧩 Vấn đề
Ta chỉ được phép ghi **một chỗ** trong HTTP request. Nhưng cuối cùng message vẫn phải tới RabbitMQ.

### 🤔 Câu hỏi gợi mở
1. Nếu chỉ ghi vào PostgreSQL thì "ý định gửi message" được lưu ở đâu?
2. Bảng chứa ý định đó cần những cột nào để **sau này** có người gửi nó đi được?
3. Làm sao chắc chắn `Order` và dòng mới này nằm trong **cùng một transaction** với `pgx/v5`?
4. Payload nên là gì: struct `Order` hay một kiểu dữ liệu riêng (`orderPlacedEvent`)? Vì sao?

<details>
<summary>💡 Gợi ý</summary>

- Với `pgxpool.Pool`, gọi `pool.Begin(ctx)` để mở một `pgx.Tx`, dùng `defer tx.Rollback(ctx)` rồi `tx.Commit(ctx)` sau khi cả hai câu `INSERT` thành công.
- Hãy nghĩ tới "hộp thư đi" (outbox) trong email client. Bạn bấm Gửi khi đang offline, thư nằm trong Outbox và được gửi đi khi có mạng.
- Message gửi ra ngoài service là **hợp đồng (contract)** với service khác. Bạn có muốn đổi tên một trường trong `Order` mà làm vỡ Inventory không?

</details>

<details>
<summary>✅ Lời giải</summary>

Thêm bảng `ordering.outbox_messages` vào **cùng database** (`orderingdb`) với `ordering.orders`:

| Cột | Ý nghĩa |
|---|---|
| `id` (`uuid`, PK) | Định danh duy nhất của message. Sau này nó sẽ cực kỳ quan trọng (Bước 4) |
| `type` | Loại sự kiện, ví dụ `order.placed` |
| `payload` (`jsonb`) | Nội dung sự kiện đã serialize |
| `occurred_at` | Thời điểm phát sinh |
| `processed_at` (nullable) | `NULL` nghĩa là chưa gửi |

Tạo migration `internal/ordering/migrations/002_outbox.sql` (goose sẽ tự chạy khi `ordering-api` khởi động vì `migrations/*.sql` đã được `go:embed`):

```sql
-- +goose Up
CREATE TABLE IF NOT EXISTS ordering.outbox_messages (
    id           UUID         PRIMARY KEY,
    type         VARCHAR(200) NOT NULL,
    payload      JSONB        NOT NULL,
    occurred_at  TIMESTAMPTZ  NOT NULL,
    processed_at TIMESTAMPTZ  NULL
);

-- +goose Down
DROP TABLE IF EXISTS ordering.outbox_messages;
```

Cài `github.com/google/uuid` để sinh UUIDv7 (`go get github.com/google/uuid`).

```go
// internal/ordering/outbox.go
package ordering

import (
	"time"

	"github.com/google/uuid"
)

type OutboxMessage struct {
	ID          uuid.UUID
	Type        string
	Payload     []byte
	OccurredAt  time.Time
	ProcessedAt *time.Time
}

// Contract: tách biệt với struct Order
type OrderPlacedEvent struct {
	OrderID   int64     `json:"order_id"`
	ProductID int64     `json:"product_id"`
	Quantity  int       `json:"quantity"`
	PlacedAt  time.Time `json:"placed_at"`
}
```

Trong `internal/ordering/store.go`, ghi cả `orders` và `outbox_messages` trong **cùng một `pgx.Tx`**:

```go
func (s *Store) CreateWithOutbox(ctx context.Context, o *Order) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx) // no-op nếu đã Commit thành công

	err = tx.QueryRow(ctx, `
		INSERT INTO ordering.orders (customer_name, product_id, quantity, unit_price, total_amount, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id
	`, o.CustomerName, o.ProductID, o.Quantity, o.UnitPrice.StringFixed(2), o.TotalAmount.StringFixed(2), o.Status, o.CreatedAt).Scan(&o.ID)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	msgID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("new outbox id: %w", err)
	}
	payload, err := json.Marshal(OrderPlacedEvent{
		OrderID:   o.ID,
		ProductID: o.ProductID,
		Quantity:  o.Quantity,
		PlacedAt:  o.CreatedAt,
	})
	if err != nil {
		return fmt.Errorf("marshal order_placed: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO ordering.outbox_messages (id, type, payload, occurred_at)
		VALUES ($1, $2, $3, $4)
	`, msgID, "order.placed", payload, o.CreatedAt); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}

	return tx.Commit(ctx) // 1 transaction: cả 2 dòng cùng commit hoặc cùng rollback
}
```

Trong `internal/ordering/handler.go`, `place` chỉ cần gọi `h.store.CreateWithOutbox(r.Context(), o)` và trả `201 Created` — **xóa bỏ** lời gọi `h.publishOrderPlaced(...)` khỏi HTTP handler.

</details>

### 🧪 Kiểm chứng
- Chạy `docker compose up --build`, đặt 1 đơn hàng qua `POST http://localhost:8081/api/orders`, rồi query `orderingdb`: `ordering.orders` và `ordering.outbox_messages` mỗi bảng có thêm 1 dòng.
- **S3:** gửi request có `quantity = 0`. `NewOrder` trả về `ErrInvalidInput` (HTTP 400), và **cả hai bảng** đều không có dòng mới.
- *Thử thêm:* trả về lỗi giả trước `tx.Commit(ctx)`. `defer tx.Rollback(ctx)` chạy và không có dòng "mồ côi" nào ở cả hai bảng.

### ⚠️ Vấn đề mới
Message nằm yên trong database. **Chưa ai gửi nó tới RabbitMQ cả.**

---

## Bước 2: Ai sẽ gửi message đi, và đánh dấu "đã gửi" lúc nào?

### 🧩 Vấn đề
Cần một thành phần đọc `ordering.outbox_messages` và publish lên RabbitMQ, **tách khỏi HTTP request** của client (yêu cầu F2, NF2, NF4).

### 🤔 Câu hỏi gợi mở
1. Thành phần đó chạy ở đâu và chạy khi nào? Gắn với request hay chạy nền bằng goroutine?
2. Nó tìm các message "chưa gửi" bằng cách nào?
3. **Câu hỏi quan trọng nhất:** nên cập nhật `processed_at` **trước** hay **sau** khi publish? Hãy phân tích crash ở từng thời điểm.
4. Từ câu 3, hệ thống đảm bảo **at-most-once** hay **at-least-once**?

<details>
<summary>💡 Gợi ý</summary>

- Trong Go, khởi chạy một goroutine nền trong `cmd/ordering/main.go` nhận chung `ctx` (từ `signal.NotifyContext`) để tắt êm (graceful shutdown) khi nhận `SIGINT`/`SIGTERM`.
- Với câu 3, hãy vẽ timeline: `đọc → publish → đánh dấu`. Rồi thử đổi chỗ thành `đọc → đánh dấu → publish`. Đặt dấu ❌ crash vào giữa từng cặp bước. Trường hợp nào **mất** message? Trường hợp nào **gửi lặp**?
- Problem statement (NF1) nói gì: chấp nhận mất hay chấp nhận trùng?

</details>

<details>
<summary>✅ Lời giải</summary>

**Phân tích câu 3:**

| Thứ tự | Crash ở giữa | Hậu quả |
|---|---|---|
| Đánh dấu → Publish | Đã đánh dấu, chưa publish | ❌ **Mất** message (at-most-once) |
| Publish → Đánh dấu | Đã publish, chưa đánh dấu | 🔁 Lần sau gửi **lại** (at-least-once) |

Yêu cầu NF1 là tối thiểu **at-least-once** ("chấp nhận trùng, không chấp nhận mất"), nên ta chọn **publish xong rồi mới đánh dấu**.

Thành phần này gọi là **Message Relay** (hay Outbox Processor / Dispatcher). Phiên bản đơn giản nhất là **polling**:

```go
// internal/ordering/relay.go
package ordering

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/system-design/go-transactional-outbox/internal/platform/mq"
)

const exchangeName = "ordering.events"

type Relay struct {
	pool *pgxpool.Pool
	mq   *mq.Client
}

func NewRelay(pool *pgxpool.Pool, mqClient *mq.Client) *Relay {
	return &Relay{pool: pool, mq: mqClient}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil {
				slog.Error("outbox relay failed; will retry", "err", err)
			}
		}
	}
}

func (r *Relay) processBatch(ctx context.Context) error {
	rows, err := r.pool.Query(ctx, `
		SELECT id, type, payload, occurred_at
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
		ORDER BY occurred_at
		LIMIT 20
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.Type, &m.Payload, &m.OccurredAt); err != nil {
			return err
		}
		batch = append(batch, m)
	}
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return err
	}

	ch, err := r.mq.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil); err != nil {
		return err
	}

	for _, msg := range batch {
		err := ch.PublishWithContext(ctx, exchangeName, msg.Type, false, false, amqp.Publishing{
			ContentType: "application/json",
			Body:        msg.Payload,
		})
		if err != nil {
			return err
		}

		// Đánh dấu SAU khi publish
		if _, err := r.pool.Exec(ctx,
			`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
			msg.ID,
		); err != nil {
			return err
		}
	}
	return nil
}
```

Khởi chạy trong `cmd/ordering/main.go`:

```go
relay := ordering.NewRelay(pool, mqClient)
go relay.Run(ctx)
```

Lưu ý: `mq.Client` trong `internal/platform/mq/mq.go` đã hỗ trợ dial lại khi kết nối đứt, nên khi RabbitMQ down rồi lên lại, `r.mq.Channel()` sẽ tự nối lại.

</details>

### 🧪 Kiểm chứng
- Vào RabbitMQ Management UI (`http://localhost:15672`, `guest`/`guest`), tạo tạm một queue và bind vào exchange `ordering.events` với routing key `order.*`. Đặt đơn, rồi thấy message xuất hiện.
- **S1:** chạy `docker compose stop rabbitmq` rồi đặt vài đơn. API vẫn trả `201`, bảng `ordering.outbox_messages` tồn đọng các dòng `processed_at IS NULL`. Chạy `docker compose start rabbitmq`, message lần lượt được gửi đi.
- **S2:** chạy `docker compose kill ordering-api` ngay sau khi `POST /api/orders` trả `201` (hoặc đặt log/sleep trước khi relay kịp poll). Chạy `docker compose start ordering-api`, message vẫn được gửi.

### ⚠️ Vấn đề mới
`ch.PublishWithContext` trả về `nil` **không có nghĩa là broker đã nhận và lưu message**. Ta có thể đánh dấu "đã gửi" cho một message đã rơi mất trên đường đi.

---

## Bước 3: Publish "thành công" có thật sự thành công không?

### 🧩 Vấn đề
Toàn bộ đảm bảo at-least-once dựa trên giả định: "publish xong thì message đã an toàn". Giả định này có đúng không?

### 🤔 Câu hỏi gợi mở
1. Mặc định, `PublishWithContext` trong `amqp091-go` chờ tới lúc nào? Ghi xong vào TCP socket hay broker xác nhận?
2. Nếu exchange `ordering.events` tồn tại nhưng **không có queue nào bind** thì message đi đâu?
3. Nếu RabbitMQ restart thì message đang nằm trong queue có còn không?
4. Có bao nhiêu "chỗ" message có thể mất **sau** khi rời khỏi Outbox?

<details>
<summary>💡 Gợi ý</summary>

Tìm hiểu 3 khái niệm của RabbitMQ: **publisher confirms** (`ch.Confirm(false)` + `PublishDeferredConfirmWithContext`), cờ **mandatory** (`mandatory = true` + `ch.NotifyReturn`), và **durable queue + persistent message** (`amqp.Persistent`).

</details>

<details>
<summary>✅ Lời giải</summary>

| Chỗ mất | Biện pháp |
|---|---|
| Message chưa tới broker / broker từ chối | **Publisher confirms**: bật `ch.Confirm(false)` và đợi broker `ack` mới coi là thành công |
| Không có queue nào nhận (unroutable) | `mandatory: true` kết hợp `ch.NotifyReturn`, khi đó broker trả message về và publish bị coi là lỗi |
| Broker restart | Exchange và queue **durable**, message **persistent** (`DeliveryMode: amqp.Persistent`) |

Với `github.com/rabbitmq/amqp091-go`:

```go
func publishConfirmed(ctx context.Context, ch *amqp.Channel, msg OutboxMessage) error {
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable confirm mode: %w", err)
	}

	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	dc, err := ch.PublishDeferredConfirmWithContext(
		ctx,
		exchangeName,
		msg.Type, // routing key: "order.placed"
		true,     // mandatory: true -> trả về qua returns nếu không có queue nào bind
		false,
		amqp.Publishing{
			MessageId:    msg.ID.String(), // ⭐ dùng ở Bước 4
			Type:         msg.Type,
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // ghi xuống đĩa (DeliveryMode = 2)
			Timestamp:    msg.OccurredAt,
			Body:         msg.Payload,
		},
	)
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}

	ack, err := dc.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait confirm: %w", err)
	}
	if !ack {
		return errors.New("broker nacked message")
	}

	// RabbitMQ gửi basic.return TRƯỚC basic.ack khi mandatory = true và unroutable
	select {
	case ret := <-returns:
		return fmt.Errorf("unroutable message (reply=%d %s)", ret.ReplyCode, ret.ReplyText)
	default:
		return nil
	}
}
```

Ai khai báo queue? Phía **consumer** (`inventory-api`) khai báo queue `inventory.order-placed` (durable) và bind vào `ordering.events` với routing key `order.placed`. Hệ quả là nếu Inventory **chưa từng chạy** thì message sẽ unroutable. Với `mandatory: true`, `returns` nhận được tín hiệu trả về, publish thất bại, và message được giữ lại trong outbox thay vì mất âm thầm. Đây đúng là hành vi ta muốn.

> 🧠 *Kỹ năng #2:* Một đảm bảo end-to-end chỉ mạnh bằng **mắt xích yếu nhất**. Hãy liệt kê từng chặng message đi qua và hỏi "mất ở đây được không?".

</details>

### 🧪 Kiểm chứng
- Xóa queue `inventory.order-placed` trong RabbitMQ UI rồi đặt đơn. `publishConfirmed` trả lỗi `unroutable message`, dòng outbox vẫn giữ `processed_at IS NULL`.
- Tạo lại queue (hoặc bật `inventory-api`), restart container RabbitMQ khi queue đang có message. Message vẫn còn vì queue durable và message persistent.

### ⚠️ Vấn đề mới
At-least-once nghĩa là **sẽ có lúc gửi trùng**, ví dụ crash sau khi nhận broker `ack` nhưng trước khi lưu `processed_at`. Nếu Inventory gọi `Product.Reserve` 2 lần thì tồn kho sai.

---

## Bước 4: Nhận trùng thì sao? (Consumer idempotency / Inbox)

### 🧩 Vấn đề
Inventory có thể nhận cùng một `order.placed` **nhiều lần** (kịch bản S4, cộng với redelivery của chính RabbitMQ). `Product.Reserve` ([product.go](../internal/inventory/product.go)) **không** idempotent: gọi 2 lần là trừ kho 2 lần.

### 🤔 Câu hỏi gợi mở
1. Làm sao consumer **nhận ra** "mình đã xử lý message này rồi"? Nó cần thứ gì gắn với message?
2. Lưu thông tin "đã xử lý" ở đâu? Nếu lưu ở chỗ khác với `inventory.products` thì có lặp lại bài toán dual-write không?
3. Nên `Ack` RabbitMQ **trước** hay **sau** khi commit DB? (Đây là câu hỏi Bước 2 nhưng ở chiều ngược lại.)
4. Nếu `Product.Reserve` trả về `ErrInsufficientStock` (hết hàng) thì có nên requeue không? Còn nếu gặp `ErrConflict` (`xmin` optimistic lock) hoặc lỗi DB tạm thời thì sao?

<details>
<summary>💡 Gợi ý</summary>

- Bạn đã đặt `MessageId: msg.ID.String()` ở Bước 3. ID đó **ổn định** qua mọi lần gửi lại.
- Áp dụng lại đúng "mẹo" của Bước 1: muốn 2 việc nguyên tử thì cho chúng vào **cùng một `pgx.Tx` của cùng một DB** (`inventorydb`).
- Lỗi nghiệp vụ (`ErrInsufficientStock`, `ErrNotFound`, `ErrInvalidInput`) không tự hết khi thử lại. Lỗi hạ tầng (DB timeout) hay xung đột đồng thời (`ErrConflict`) thì có thể thử lại được.

</details>

<details>
<summary>✅ Lời giải</summary>

Đây là **Inbox pattern**, "hình ảnh phản chiếu" của Outbox ở phía nhận. Tạo migration `internal/inventory/migrations/002_inbox.sql`:

| Cột | Ý nghĩa |
|---|---|
| `message_id` (`uuid`) | Lấy từ `d.MessageId` |
| `consumer` (`text`) | Cho phép nhiều consumer khác nhau cùng xử lý một message |
| `processed_at` | Thời điểm xử lý |
| PK = (`message_id`, `consumer`) | Chính **unique constraint** sẽ chặn trùng |

```sql
-- +goose Up
CREATE TABLE IF NOT EXISTS inventory.processed_messages (
    message_id   UUID        NOT NULL,
    consumer     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (message_id, consumer)
);

-- +goose Down
DROP TABLE IF EXISTS inventory.processed_messages;
```

Luồng xử lý trong **một `pgx.Tx`** (trong `internal/inventory/store.go`):

```go
func (s *Store) ReserveWithInbox(ctx context.Context, messageID uuid.UUID, consumer string, productID int64, qty int) (alreadyProcessed bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO inventory.processed_messages (message_id, consumer, processed_at)
		VALUES ($1, $2, now())
		ON CONFLICT DO NOTHING
	`, messageID, consumer)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return true, nil // đã xử lý rồi -> bỏ qua
	}

	// Dùng FOR UPDATE hoặc giữ nguyên xmin optimistic lock trong cùng tx
	p, err := scanProduct(tx.QueryRow(ctx, `
		SELECT id, sku, name, price::text, available_quantity, reserved_quantity, updated_at, xmin::text::bigint
		FROM inventory.products
		WHERE id = $1
	`, productID))
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, err
	}

	if err := p.Reserve(qty); err != nil {
		return false, err
	}

	var newVersion int64
	err = tx.QueryRow(ctx, `
		UPDATE inventory.products
		SET available_quantity = $2, reserved_quantity = $3, updated_at = $4
		WHERE id = $1 AND xmin = $5::text::xid
		RETURNING xmin::text::bigint
	`, p.ID, p.AvailableQuantity, p.ReservedQuantity, p.UpdatedAt, fmt.Sprintf("%d", p.Version)).Scan(&newVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrConflict
	}
	if err != nil {
		return false, err
	}

	return false, tx.Commit(ctx)
}
```

Trong `internal/inventory/consumer.go`:

```go
const (
	exchangeName = "ordering.events"
	queueName    = "inventory.order-placed"
	routingKey   = "order.placed"
	consumerName = "inventory-consumer"
)

// Trong consume():
// 1. ch.Qos(10, 0, false)
// 2. ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil)
// 3. ch.QueueDeclare(queueName, true, false, false, false, nil)
// 4. ch.QueueBind(queueName, routingKey, exchangeName, false, nil)
// 5. ch.Consume(queueName, consumerName, false /* autoAck */, false, false, false, nil)

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	msgID, err := uuid.Parse(d.MessageId)
	if err != nil {
		slog.Warn("missing or invalid message_id", "message_id", d.MessageId, "err", err)
		_ = d.Ack(false) // payload lỗi vĩnh viễn -> không requeue
		return
	}

	var evt orderPlacedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		slog.Warn("invalid order_placed payload", "message_id", msgID, "err", err)
		_ = d.Ack(false)
		return
	}

	dup, err := c.store.ReserveWithInbox(ctx, msgID, consumerName, evt.ProductID, evt.Quantity)
	if err != nil {
		if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidInput) {
			slog.Warn("business rejection", "message_id", msgID, "order_id", evt.OrderID, "err", err)
			_ = d.Ack(false) // không requeue lỗi nghiệp vụ
			// (Ngoài phạm vi: phát StockReservationFailed qua outbox của Inventory)
			return
		}
		// ErrConflict hoặc lỗi DB tạm thời -> requeue để thử lại
		slog.Error("transient failure, requeuing", "message_id", msgID, "order_id", evt.OrderID, "err", err)
		_ = d.Nack(false, true)
		return
	}

	if dup {
		slog.Info("duplicate message ignored", "message_id", msgID)
	} else {
		slog.Info("reserved stock for order", "message_id", msgID, "order_id", evt.OrderID, "product_id", evt.ProductID, "quantity", evt.Quantity)
	}
	_ = d.Ack(false) // ack SAU khi commit DB
}
```

**Ack trước hay sau?** Ack **sau** commit. Crash giữa commit và ack thì message được giao lại, và Inbox chặn trùng. Ack trước rồi crash thì mất message.

> 🧠 *Kỹ năng #3:* Khi đã tìm ra một lời giải hay, hãy hỏi "**nó có áp dụng lại được ở chỗ khác không?**". Inbox chính là Outbox lật ngược.

> 💭 *Câu hỏi thêm:* `order_id` cũng là định danh duy nhất. Có thể dùng nó làm khóa idempotency thay cho `message_id` không? Khi nào thì nên làm vậy, khi nào thì không? (Gợi ý: một đơn hàng có thể sinh nhiều loại sự kiện như `order.placed`, `order.cancelled`.)

</details>

### 🧪 Kiểm chứng
- Trong RabbitMQ UI, **publish lại thủ công** đúng message đó vào `ordering.events` (cùng `message_id`, routing key `order.placed`). Kiểm tra `GET http://localhost:8082/api/products`: `reserved_quantity` không đổi, log in `duplicate message ignored`.
- Giả lập crash ngay trước `d.Ack(false)` rồi khởi động lại `inventory-api`. Message được redeliver và không bị trừ kho lần 2.
- Đặt hàng `HUB-001` (`product_id: 4`, tồn kho `0`). Log ghi nhận `business rejection` (`insufficient stock`), message không lặp vô hạn.

### ⚠️ Vấn đề mới
Scale `ordering-api` lên 2 instance thì **cả hai** `Relay` cùng đọc thấy các message chưa gửi và **cùng gửi**. Inbox chặn được hậu quả, nhưng ta đang lãng phí và tạo trùng lặp hàng loạt.

---

## Bước 5: Nhiều instance cùng xử lý outbox

### 🧩 Vấn đề
N instance thì mỗi message có thể bị gửi N lần (S5). Ta muốn mỗi message **thường** chỉ do một instance gửi, và vẫn tận dụng được nhiều instance.

### 🤔 Câu hỏi gợi mở
1. Các lựa chọn: chỉ cho **1 instance** chạy relay (leader election), hay để **mọi instance cùng chạy nhưng chia việc**?
2. PostgreSQL có cơ chế nào để "khóa những dòng tôi đang xử lý, các instance khác **bỏ qua** chúng thay vì chờ"?
3. Khóa được giữ bao lâu? Giữ khóa trong lúc gọi mạng tới RabbitMQ có vấn đề gì?
4. Nếu instance giữ khóa bị crash thì khóa có được nhả không?

<details>
<summary>💡 Gợi ý</summary>

Tìm hiểu `SELECT ... FOR UPDATE SKIP LOCKED`. Đó là cách PostgreSQL được dùng làm job queue.

</details>

<details>
<summary>✅ Lời giải</summary>

**Cách 1: `FOR UPDATE SKIP LOCKED` trong một transaction** (đơn giản, phổ biến):

```go
func (r *Relay) processBatch(ctx context.Context) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, type, payload, occurred_at
		FROM ordering.outbox_messages
		WHERE processed_at IS NULL
		ORDER BY occurred_at
		LIMIT 20
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return err
	}

	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.Type, &m.Payload, &m.OccurredAt); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return err
	}

	ch, err := r.mq.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	for _, msg := range batch {
		if err := publishConfirmed(ctx, ch, msg); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
			msg.ID,
		); err != nil {
			return err
		}
	}

	return tx.Commit(ctx) // nhả khóa
}
```

- Instance A khóa dòng 1–20, instance B **bỏ qua** chúng và lấy dòng 21–40.
- Crash thì connection đứt, PostgreSQL **tự rollback và nhả khóa**, và message được xử lý lại.

**Đánh đổi (câu 3):** transaction mở trong suốt lúc publish cả batch. Batch lớn hoặc broker chậm sẽ dẫn tới transaction dài và chiếm connection trong `pgxpool`. Hãy giữ batch nhỏ (ví dụ 20).

**Cách 2: Lease / claim** (khi publish có thể chậm):
1. Transaction ngắn: `UPDATE ... SET locked_by = $1, locked_until = now() + interval '30 seconds' WHERE id IN (SELECT id ... FOR UPDATE SKIP LOCKED) RETURNING *`.
2. Publish **ngoài** transaction.
3. Cập nhật `processed_at`.
4. Instance chết thì lease hết hạn, instance khác nhận lại.

**Cách 3: Leader election** (1 instance xử lý, ví dụ `pg_try_advisory_lock`). Cách này đơn giản và giữ thứ tự tốt, nhưng throughput bị giới hạn ở 1 instance.

> Với project học tập này, **Cách 1** là đủ. Hãy tự viết thêm Cách 2 nếu muốn đào sâu.

Thêm partial index để query nhanh (trong migration):

```sql
CREATE INDEX IF NOT EXISTS ix_outbox_unprocessed
    ON ordering.outbox_messages (occurred_at)
    WHERE processed_at IS NULL;
```

</details>

### 🧪 Kiểm chứng
- Bỏ `container_name` và port mapping cố định (hoặc chạy `docker compose up --scale ordering-api=2`). Bắn 200 đơn bằng script vòng lặp `curl` hoặc `k6`. Xem log của 2 container: mỗi `message_id` chỉ được publish bởi 1 instance (trừ khi có crash).

### ⚠️ Vấn đề mới
Nếu một message **luôn luôn** lỗi khi publish (payload hỏng, routing sai), relay sẽ thử lại nó **mãi mãi**. Vì `ORDER BY occurred_at`, nó còn có thể **chặn** cả batch phía sau.

---

## Bước 6: Message độc (poison message) và lỗi kéo dài

### 🧩 Vấn đề
Không phải lỗi nào cũng tạm thời. Ta cần phân biệt "thử lại sau" với "bỏ cuộc và báo động", và không để một message hỏng làm tắc cả hàng đợi.

### 🤔 Câu hỏi gợi mở
1. Cần lưu thêm thông tin gì để biết một message đã thất bại bao nhiêu lần, vì sao?
2. Nếu RabbitMQ chết 10 phút, có nên thử lại mỗi giây không?
3. Sau bao nhiêu lần thì dừng? Message bị dừng thì đi đâu?
4. Lỗi của **một** message có nên làm hỏng cả batch không?

<details>
<summary>💡 Gợi ý</summary>

Exponential backoff, dead-letter. Và hãy xử lý lỗi **cho từng message** thay vì `return err` để rollback cả batch.

</details>

<details>
<summary>✅ Lời giải</summary>

Thêm cột cho `ordering.outbox_messages`:

| Cột | Ý nghĩa |
|---|---|
| `attempt_count` (`int NOT NULL DEFAULT 0`) | Số lần đã thử |
| `last_error` (`text`, nullable) | Lý do lỗi gần nhất |
| `next_attempt_at` (`timestamptz`, nullable) | Chưa đến giờ thì bỏ qua |
| `failed_at` (`timestamptz`, nullable) | Đánh dấu "chết" sau N lần (dead-letter) |

Query lấy batch:

```sql
SELECT id, type, payload, occurred_at, attempt_count
FROM ordering.outbox_messages
WHERE processed_at IS NULL
  AND failed_at IS NULL
  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
ORDER BY occurred_at
LIMIT 20
FOR UPDATE SKIP LOCKED;
```

Xử lý từng message trong vòng lặp:

```go
const maxAttempts = 5

for _, msg := range batch {
	if err := publishConfirmed(ctx, ch, msg); err != nil {
		// Nếu lỗi là do mất kết nối broker (amqp.ErrClosed / net.Error),
		// dừng vòng lặp sớm thay vì tăng attempt_count của mọi message.
		if isBrokerConnectionError(err) {
			return err
		}

		attempts := msg.AttemptCount + 1
		if attempts >= maxAttempts {
			_, _ = tx.Exec(ctx, `
				UPDATE ordering.outbox_messages
				SET attempt_count = $2, last_error = $3, failed_at = now()
				WHERE id = $1
			`, msg.ID, attempts, err.Error())
		} else {
			backoff := time.Duration(1<<attempts) * time.Second // 2^n giây (nên đặt trần, vd 5 phút)
			_, _ = tx.Exec(ctx, `
				UPDATE ordering.outbox_messages
				SET attempt_count = $2, last_error = $3, next_attempt_at = now() + $4::interval
				WHERE id = $1
			`, msg.ID, attempts, err.Error(), backoff.String())
		}
		continue
	}

	if _, err := tx.Exec(ctx,
		`UPDATE ordering.outbox_messages SET processed_at = now() WHERE id = $1`,
		msg.ID,
	); err != nil {
		return err
	}
}
```

Phân biệt thêm: nếu **cả broker** chết (mất kết nối) thì dừng cả vòng lặp và chờ, thay vì tăng `attempt_count` cho mọi message. Đó là lỗi hạ tầng chứ không phải lỗi của riêng message.

Phía consumer cũng tương tự: cấu hình **Dead-Letter Exchange** (`x-dead-letter-exchange`) cho queue `inventory.order-placed` (kết hợp quorum queue + `x-delivery-limit`) để message lỗi nhiều lần không bị requeue vô hạn.

</details>

### 🧪 Kiểm chứng
- Chèn tay một dòng vào `ordering.outbox_messages` có `type = 'unknown.event'` (không có queue nào bind). Quan sát `attempt_count` tăng dần theo khoảng cách backoff, rồi bị đánh dấu `failed_at`. Các đơn hàng thật (`order.placed`) vẫn gửi bình thường.

### ⚠️ Vấn đề mới
Retry, backoff và nhiều instance đều làm **xáo trộn thứ tự** gửi. Điều đó có quan trọng không?

---

## Bước 7: Thứ tự message

### 🧩 Vấn đề
Giả sử sau này có `order.placed` rồi `order.cancelled` cho **cùng một đơn**. Nếu Inventory nhận `order.cancelled` trước thì sao? (S6)

### 🤔 Câu hỏi gợi mở
1. Cần thứ tự **toàn cục** hay chỉ thứ tự **theo từng đơn hàng**?
2. Những yếu tố nào trong thiết kế hiện tại đã phá thứ tự? (Bước 5, Bước 6, nhiều consumer, requeue...)
3. Đảm bảo thứ tự tuyệt đối tốn gì? Có cách nào để consumer **không cần** thứ tự hoàn hảo không?

<details>
<summary>💡 Gợi ý</summary>

`occurred_at` có thể trùng nhau, và đồng hồ giữa các container có thể lệch. UUIDv7 có tính tăng dần theo thời gian. Hãy nghĩ tới "phiên bản" (`version`) của aggregate.

</details>

<details>
<summary>✅ Lời giải</summary>

- Thứ tự toàn cục **rất đắt**: cần 1 relay, 1 consumer, không song song. Hầu hết nghiệp vụ chỉ cần **thứ tự theo aggregate** (theo `order_id`).
- Những gì phá thứ tự: `SKIP LOCKED` với nhiều instance, backoff của một message, `Qos(prefetch > 1)` với consumer song song, `Nack(requeue: true)`.

**Các mức giải pháp, tăng dần độ phức tạp:**
1. Sắp xếp ổn định: `ORDER BY id` (UUIDv7) hoặc thêm cột `BIGSERIAL sequence`.
2. Khi một message của aggregate X đang lỗi, **không** gửi các message sau của X (kiểm tra theo cột `aggregate_id`).
3. **Consumer chịu được lệch thứ tự** (cách thực tế nhất):
   - Kèm `aggregate_version` trong event. Consumer bỏ qua event có version ≤ version đã xử lý.
   - Hoặc thiết kế state machine: nhận `order.cancelled` trước `order.placed` thì ghi nhận "đơn đã hủy", và `order.placed` đến sau sẽ bị bỏ qua.

> 🧠 *Kỹ năng #4:* Đừng mặc định yêu cầu mạnh nhất. Hãy hỏi "**nghiệp vụ thực sự cần mức đảm bảo nào?**". Thường thì nới lỏng yêu cầu ở một chỗ (consumer chịu lệch) sẽ rẻ hơn nhiều so với siết chặt ở chỗ khác (thứ tự toàn cục).

</details>

### 🧪 Kiểm chứng
- (Tùy chọn) Thêm `order.cancelled` qua outbox và cho Inventory hỗ trợ `Release`. Tạm dừng relay, đặt rồi hủy ngay một đơn, đảo thứ tự gửi bằng tay, rồi kiểm tra consumer xử lý đúng.

### ⚠️ Vấn đề mới
Polling mỗi 1 giây thì message trễ tới 1 giây. Polling mỗi 50ms thì database bị "dội" query liên tục dù không có gì.

---

## Bước 8: Độ trễ và tải của polling

### 🧩 Vấn đề
Đánh đổi giữa **độ trễ** và **tải DB**.

### 🤔 Câu hỏi gợi mở
1. Khi vừa có batch đầy (20 dòng) thì có nên ngủ 1 giây không?
2. Goroutine xử lý `POST /api/orders` vừa commit outbox có thể "đánh thức" `Relay` ngay không?
3. PostgreSQL có cơ chế pub/sub nhẹ nào không?
4. Có cách nào **không cần polling** không? Đánh đổi là gì?

<details>
<summary>✅ Lời giải</summary>

Các tối ưu, từ dễ tới khó:
1. **Adaptive polling:** batch đầy (`len(batch) == 20`) thì lặp ngay không cần đợi ticker; batch rỗng thì ngủ lâu hơn (có trần).
2. **Tín hiệu trong process (Go channel):** dùng buffered channel `notify := make(chan struct{}, 1)`:

```go
// Gọi sau tx.Commit(ctx) — non-blocking, nhiều request gọi cùng lúc cũng chỉ gộp thành 1 tín hiệu
func (r *Relay) Notify() {
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

// Trong Relay.Run(ctx):
for {
	select {
	case <-ctx.Done():
		return
	case <-r.notify:
	case <-ticker.C:
	}
	if err := r.processBatch(ctx); err != nil {
		slog.Error("outbox relay failed", "err", err)
	}
}
```

3. **`LISTEN/NOTIFY` của PostgreSQL:** trigger `AFTER INSERT` trên `ordering.outbox_messages` gọi `pg_notify('outbox_events', '')`, và mọi instance được đánh thức ngay qua kết nối `pgx.Conn.WaitForNotification`. Polling vẫn giữ làm lưới an toàn, vì `NOTIFY` không bền vững.
4. **CDC / Transaction log tailing** (Debezium, PostgreSQL logical replication): đọc WAL, không polling, độ trễ thấp. Đổi lại phải thêm hạ tầng. (Ngoài phạm vi.)

> Nguyên tắc: **tín hiệu để nhanh, polling để đúng.** Đừng bao giờ dựa *chỉ* vào tín hiệu không bền vững.

</details>

### ⚠️ Vấn đề mới
Hiện tại `CreateWithOutbox` đang **tự tay** tạo `OutboxMessage`. Khi thêm endpoint thứ 2, thứ 3 (confirm, cancel...), dev rất dễ **quên** ghi outbox, hoặc ghi ở một transaction riêng và phá vỡ tính nguyên tử.

---

## Bước 9: Không để developer quên ghi outbox

### 🧩 Vấn đề
Tính đúng đắn không nên phụ thuộc vào việc mỗi dev nhớ viết đúng vài dòng code ở từng handler hay method của `Store`.

### 🤔 Câu hỏi gợi mở
1. Ai là người **biết** "một đơn hàng vừa được đặt"? HTTP handler hay chính `Order`?
2. Có điểm chung nào trong `ordering.Store` mà **mọi** thao tác ghi `Order` đều đi qua trước khi commit?
3. Sự kiện nội bộ (domain event) và sự kiện gửi ra ngoài (integration event) có nên là một không?

<details>
<summary>💡 Gợi ý</summary>

Gắn một slice `events []DomainEvent` trên `Order` (tương tự AggregateRoot). Khi `Store` lưu `Order` trong một `pgx.Tx`, nó tự động xả (`PullEvents()`) toàn bộ domain events, map sang integration events, và insert vào `ordering.outbox_messages` trong **cùng transaction** đó.

</details>

<details>
<summary>✅ Lời giải</summary>

1. `Order` **tự ghi nhận** sự kiện khi chuyển trạng thái:

```go
// internal/ordering/order.go
type DomainEvent interface {
	EventType() string
}

type Order struct {
	// ... các trường hiện có
	events []DomainEvent
}

func (o *Order) record(e DomainEvent) { o.events = append(o.events, e) }

func (o *Order) PullEvents() []DomainEvent {
	evts := o.events
	o.events = nil
	return evts
}
```

Trong `NewOrder(...)`, ghi nhận sự kiện; tương tự khi thêm `o.Confirm()` hay `o.Cancel()`.

2. Helper dùng chung trong `internal/ordering/store.go` tự động ghi outbox **trong cùng `tx`**:

```go
func (s *Store) insertOutboxEvents(ctx context.Context, tx pgx.Tx, o *Order) error {
	for _, evt := range o.PullEvents() {
		msgType, payload, ok, err := mapToIntegrationEvent(o, evt)
		if err != nil {
			return err
		}
		if !ok {
			continue // không phải domain event nào cũng cần phát ra ngoài
		}
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO ordering.outbox_messages (id, type, payload, occurred_at)
			VALUES ($1, $2, $3, now())
		`, id, msgType, payload); err != nil {
			return err
		}
	}
	return nil
}
```

3. Handler chỉ còn là `h.store.Create(r.Context(), o)`. Handler **không còn biết tới RabbitMQ hay bảng outbox** — thậm chí bạn có thể xóa hẳn `mq *mq.Client` khỏi `ordering.Handler`. Không còn gì để quên.

**Domain event và integration event khác nhau:** domain event là chi tiết nội bộ của `ordering`, tự do thay đổi. Integration event là **hợp đồng công khai** với `inventory`, phải giữ tương thích ngược (versioning). Vì vậy cần một lớp mapping (`mapToIntegrationEvent`).

</details>

### 🧪 Kiểm chứng
- Thêm `OrderConfirmed` / `OrderCancelled` chỉ bằng cách `o.record(...)` trong `Confirm()` / `Cancel()`. HTTP handler không cần chạm tới outbox hay RabbitMQ, nhưng `ordering.outbox_messages` vẫn tự động có dòng mới trong cùng transaction.

### ⚠️ Vấn đề mới
Hệ thống chạy đúng, nhưng khi có sự cố, làm sao **biết** outbox đang tồn đọng? Và bảng outbox/inbox sẽ phình mãi.

---

## Bước 10: Quan sát được và dọn dẹp

### 🤔 Câu hỏi gợi mở
1. Chỉ số (metric) nào cho biết outbox đang "khỏe" hay đang tắc?
2. Làm sao theo dõi **một trace xuyên suốt** từ `POST /api/orders` → outbox → RabbitMQ → Inventory, khi giữa chúng có một khoảng **bất đồng bộ** (lưu DB rồi gửi sau)?
3. Message đã gửi giữ lại bao lâu? Xóa thế nào cho không ảnh hưởng hiệu năng?

<details>
<summary>✅ Lời giải</summary>

**Metrics** (có thể expose qua `/metrics` với Prometheus hoặc OpenTelemetry):
- `outbox_pending` (gauge): số dòng `processed_at IS NULL AND failed_at IS NULL`.
- `outbox_oldest_pending_age_seconds` (gauge): **chỉ số quan trọng nhất**. Nó tăng liên tục nghĩa là relay đang tắc.
- `outbox_published_total` / `outbox_failed_total` (counter).

**Distributed tracing qua khoảng bất đồng bộ (OpenTelemetry):**
- Khi ghi `outbox_messages`, lấy W3C `traceparent` từ `ctx` (`otel.GetTextMapPropagator().Inject(...)`) và lưu vào cột `trace_parent`.
- `Relay` extract `trace_parent` để tạo span con (hoặc span link), rồi inject `traceparent` vào `amqp.Table` (`Headers`) của message RabbitMQ.
- `inventory.Consumer` extract từ `d.Headers` để nối tiếp trace cho tới câu `UPDATE inventory.products`.

**Dọn dẹp:**
- Chạy một goroutine định kỳ (ví dụ mỗi giờ) xóa dòng `processed_at < now() - interval '7 days'`, **xóa theo lô** để tránh lock lâu và tránh bloat WAL:

```sql
DELETE FROM ordering.outbox_messages
WHERE id IN (
    SELECT id FROM ordering.outbox_messages
    WHERE processed_at < now() - interval '7 days'
    LIMIT 1000
);
```

- Bảng `inventory.processed_messages` cũng cần dọn tương tự. Thời gian giữ phải **dài hơn** khoảng thời gian tối đa mà một message có thể bị gửi lại.
- Khi khối lượng lớn: partition theo thời gian và `DROP TABLE` partition cũ.

</details>

---

## 🏁 Bức tranh hoàn chỉnh

```mermaid
flowchart LR
    subgraph Ordering["ordering-api"]
        EP["POST /api/orders"] --> DOM["NewOrder()<br/>record(OrderPlaced)"]
        DOM --> ST["Store.Create()"]
        ST --> TX[("1 pgx.Tx<br/>orders + outbox_messages")]
        REL["Relay goroutine<br/>SKIP LOCKED, retry/backoff<br/>publisher confirms"]
        TX -. "poll / notify" .-> REL
    end
    REL -- "persistent, mandatory<br/>MessageId, traceparent" --> EX["exchange ordering.events"]
    EX --> Q["queue inventory.order-placed<br/>(durable, DLX)"]
    subgraph Inventory["inventory-api"]
        CON["Consumer<br/>manual Ack"] --> TX2[("1 pgx.Tx<br/>processed_messages + products")]
    end
    Q --> CON
```

### Đối chiếu với yêu cầu

| Yêu cầu | Đạt được nhờ |
|---|---|
| F1: Nguyên tử | Bước 1 (cùng `pgx.Tx`), Bước 9 (tự động trong `Store`) |
| F2, NF2, NF4: Bất đồng bộ, không phụ thuộc broker | Bước 2 |
| F3, NF1: At-least-once, không mất | Bước 2 (đánh dấu sau publish) + Bước 3 (confirms, mandatory, durable) |
| F4, NF3: Consume & Idempotency | Bước 4 (Inbox trong cùng `pgx.Tx`) |
| S5: Nhiều instance | Bước 5 (`FOR UPDATE SKIP LOCKED`) |
| S6: Thứ tự | Bước 7 |
| Vận hành & giám sát | Bước 6, 8, 10 |

---

## 🧠 Tổng kết: các kỹ năng giải quyết vấn đề đã dùng

1. **Biến đổi bài toán** (Bước 0–1): không làm được "2 hệ thống nguyên tử", nên đổi thành "1 hệ thống nguyên tử + gửi sau".
2. **Vẽ timeline và đặt crash vào từng khe hở** (Bước 2, 4): đây là cách nhanh nhất để suy luận về hệ phân tán.
3. **Chọn chế độ hỏng chấp nhận được** (Bước 2): mất hay trùng? Chọn trùng, rồi xử lý trùng ở bước sau.
4. **Kiểm tra từng mắt xích** (Bước 3): đảm bảo end-to-end chỉ mạnh bằng chặng yếu nhất.
5. **Tái sử dụng lời giải** (Bước 4): Inbox là Outbox lật ngược. Cùng một mẹo là "cùng DB, cùng transaction".
6. **Nới lỏng yêu cầu đúng chỗ** (Bước 7): consumer chịu lệch thứ tự rẻ hơn thứ tự toàn cục.
7. **Biến tính đúng đắn thành cấu trúc** (Bước 9): đừng dựa vào trí nhớ của con người.
8. **Mỗi lời giải sinh ra vấn đề mới**: kỹ sư giỏi luôn hỏi "*rồi sao nữa?*".

> 📚 Đọc thêm: Chris Richardson, *Microservices Patterns*, chương 3 (Transactional Outbox, Transaction log tailing, Polling publisher); Pat Helland, *Life beyond Distributed Transactions*.
