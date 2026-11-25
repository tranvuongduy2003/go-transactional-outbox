# Transactional Outbox – Playground (Go & Docker Compose)

Project nền tối giản bằng **Go** + **Docker Compose** để tự cài đặt **Transactional Outbox pattern** từ đầu. **Chưa có Outbox hay Inbox** — hiện tại `POST /api/orders` dùng **naive dual-write** (lưu PostgreSQL rồi publish trực tiếp lên RabbitMQ).

## Cấu trúc

```text
cmd/
  ordering/         # main.go + Dockerfile (ordering-api)
  inventory/        # main.go + Dockerfile (inventory-api)
internal/
  ordering/         # order.go, store.go, handler.go, migrations/
  inventory/        # product.go, store.go, handler.go, consumer.go, migrations/
  platform/
    db/             # pgxpool connect + embedded SQL migrations
    mq/             # amqp091-go connection wrapper
infra/postgres/     # init-databases.sql (tạo orderingdb & inventorydb)
```

## Chạy

```powershell
docker compose up --build
```

- **Ordering API (Scalar):** http://localhost:8081/scalar
- **Inventory API (Scalar):** http://localhost:8082/scalar
- **RabbitMQ Management UI:** http://localhost:15672 (`guest` / `guest`)
- **PostgreSQL:** `localhost:5432` (`postgres` / `postgres`, DBs: `orderingdb`, `inventorydb`)

## Endpoints

| Service | Method | Route |
|---|---|---|
| Ordering | GET | `/api/orders` |
| Ordering | POST | `/api/orders` – `{ "customer_name", "product_id", "quantity", "unit_price" }` |
| Inventory | GET | `/api/products` |

## Seed data

| `product_id` | SKU | Giá | Tồn kho |
|---|---|---|---|
| `1` | KB-001 Mechanical Keyboard | 89.99 | 100 |
| `2` | MS-001 Wireless Mouse | 29.50 | 200 |
| `3` | MN-027 27" 4K Monitor | 249.00 | 20 |
| `4` | HUB-001 USB-C Hub | 39.90 | **0** (test hết hàng) |

## Tài liệu thực hành
- [docs/problem-statement.md](./docs/problem-statement.md)
- [docs/solution.md](./docs/solution.md)

## Chỗ cài Outbox & Inbox
- `internal/ordering/handler.go` (`place`): thay naive dual-write bằng lưu `outbox_messages` trong cùng transaction với `orders`, rồi relay lên RabbitMQ bằng background goroutine trong `cmd/ordering/main.go`.
- `internal/inventory/consumer.go`: thêm bảng Inbox `inventory.processed_messages` trong cùng transaction với `Product.Reserve`.
