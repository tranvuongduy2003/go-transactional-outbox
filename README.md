# Transactional Outbox – Playground (Go & Docker Compose)

Project đơn giản bằng Go để tự cài đặt Transactional Outbox pattern từ đầu.

## Chạy app

```powershell
docker compose up --build
```

- **Ordering API (Scalar):** http://localhost:8081/scalar
- **Inventory API (Scalar):** http://localhost:8082/scalar
- **RabbitMQ Management UI:** http://localhost:15672 (`guest` / `guest`)
- **PostgreSQL:** `localhost:5432` (`postgres` / `postgres`, DBs: `orderingdb`, `inventorydb`)

![Kiến trúc hệ thống](./docs/architecture.jpg)
