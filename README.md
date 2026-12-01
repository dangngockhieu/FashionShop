# FashionShop Microservices

Hệ thống thương mại điện tử thời trang (quần áo, giày dép theo biến thể size/màu) xây dựng theo kiến trúc **Microservices** với **Java 21** và **Spring Boot 4.2**, tập trung vào **Saga Orchestration**, **Transactional Outbox**, **Idempotent Consumer**, tích hợp cổng thanh toán thật (**VNPay Sandbox**), voucher, và hệ thống điểm thưởng / hạng thành viên.

> - Tài liệu kiến trúc chi tiết: [FashionShop_Microservices_Architecture.md](docs/FashionShop_Microservices_Architecture.md)

## Sơ đồ kiến trúc hệ thống

```mermaid
flowchart TB
    Client["Client (Web / Postman)"]
    VNPay["VNPay Sandbox"]
    Gateway["API Gateway (:8080) - JWT & Rate Limit"]
    Redis[("Redis (:6379)")]

    Client -->|"REST + JWT"| Gateway
    VNPay -->|"IPN Webhook (GET/POST)"| Gateway
    Gateway --- Redis

    Gateway --> Identity["identity-service (:8081)"]
    Gateway --> Catalog["catalog-service (:8082)"]
    Gateway -->|"Admin API"| Inventory["inventory-service (:8083)"]
    Gateway --> Order["order-service (:8084) - Saga Orchestrator"]
    Gateway --> Payment["payment-service (:8085)"]
    Gateway --> Promotion["promotion-service (:8086)"]
    Gateway --> Loyalty["loyalty-service (:8087)"]

    Order -->|"REST nội bộ /internal/skus"| Catalog
    Payment -->|"Create / Query / Refund"| VNPay

    Identity --- IDB[("identity_db")]
    Catalog --- CDB[("catalog_db")]
    Inventory --- InvDB[("inventory_db")]
    Order --- ODB[("order_db")]
    Payment --- PayDB[("payment_db")]
    Promotion --- ProDB[("promotion_db")]
    Loyalty --- LDB[("loyalty_db")]

    Kafka{{"Apache Kafka (:9092) - Saga & Events"}}

    Catalog <--> Kafka
    Inventory <--> Kafka
    Order <--> Kafka
    Payment <--> Kafka
    Promotion <--> Kafka
    Loyalty <--> Kafka

    Kafka --> Notification["notification-service (:8088)"]
    Notification --- Mongo[("MongoDB - notification_db")]
    Notification --> MailHog["MailHog (SMTP :1025)"]
```

## Công nghệ chính

- **Backend:** Java 21, Spring Boot 4.2.0, Spring Cloud 2026.0.0, Maven multi-module
- **API Gateway:** Spring Cloud Gateway (WebFlux), Redis Rate Limiter, OAuth2 Resource Server (JWT RS256)
- **Messaging:** Apache Kafka (KRaft), Spring Kafka
- **Database:** PostgreSQL 16 (database per service + Flyway), MongoDB 7 (`notification-service`), Redis 7
- **Thanh toán:** VNPay Sandbox (Adapter pattern, IPN webhook, đối soát, hoàn tiền)
- **Hạ tầng local:** Docker Compose, Kafka UI, MailHog; triển khai Kubernetes với Kustomize & kind

## Cấu trúc dự án

```text
FashionShop/
├── docs/                        # Tài liệu kiến trúc & ADR
├── infra/                       # Docker Compose (Postgres x7, Mongo, Redis, Kafka, MailHog)
├── libs/
│   ├── common-web/              # ApiResponse, PageResponse, ErrorCode, GlobalExceptionHandler, CorrelationIdFilter
│   └── common-messaging/        # MessageEnvelope, KafkaTopics, Transactional Outbox, Idempotent Consumer
├── services/
│   ├── api-gateway/             # :8080 - Routing, JWT, rate limit
│   ├── identity-service/        # :8081 - Đăng ký, đăng nhập, cấp JWT RS256 / JWKS
│   ├── catalog-service/         # :8082 - Sản phẩm, danh mục, SKU, giá
│   ├── inventory-service/       # :8083 - Tồn kho, giữ hàng, trừ kho, hoàn kho
│   ├── order-service/           # :8084 - Đơn hàng & Saga Orchestrator
│   ├── payment-service/         # :8085 - Thanh toán VNPay, IPN, đối soát, hoàn tiền
│   ├── promotion-service/       # :8086 - Voucher, kiểm tra & giữ lượt dùng
│   ├── loyalty-service/         # :8087 - Hạng thành viên, tích điểm & đổi điểm
│   └── notification-service/    # :8088 - Gửi email bất đồng bộ (MongoDB)
└── pom.xml                      # Parent POM quản lý chung toàn bộ monorepo
```

## Danh sách service & cổng mặc định

| Service | Port | Database / Hạ tầng |
| --- | --- | --- |
| `api-gateway` | `8080` | Redis (`6379`) |
| `identity-service` | `8081` | PostgreSQL `identity_db` (`5431`) |
| `catalog-service` | `8082` | PostgreSQL `catalog_db` (`5432`) |
| `inventory-service` | `8083` | PostgreSQL `inventory_db` (`5433`) |
| `order-service` | `8084` | PostgreSQL `order_db` (`5434`) |
| `payment-service` | `8085` | PostgreSQL `payment_db` (`5435`) |
| `promotion-service` | `8086` | PostgreSQL `promotion_db` (`5436`) |
| `loyalty-service` | `8087` | PostgreSQL `loyalty_db` (`5437`) |
| `notification-service` | `8088` | MongoDB `notification_db` (`27017`), MailHog (`1025`) |

## Hướng dẫn chạy local

### Yêu cầu
- Java 21+
- Maven 3.9+
- Docker & Docker Compose

### 1. Khởi động hạ tầng (DB, Kafka, Redis, MailHog)

```bash
docker compose -f infra/docker-compose.yml up -d
```

- **Kafka UI:** http://localhost:8090
- **MailHog UI:** http://localhost:8025

### 2. Cài đặt thư viện dùng chung & biên dịch

```bash
# Cài parent POM và libs/ vào local Maven repository (~/.m2)
mvn -pl .,libs/common-web,libs/common-messaging install -DskipTests

# Biên dịch toàn bộ 12 module
mvn test-compile -T 1C
```

### 3. Chạy từng service

```bash
mvn -pl services/catalog-service spring-boot:run
mvn -pl services/inventory-service spring-boot:run
mvn -pl services/order-service spring-boot:run
mvn -pl services/payment-service spring-boot:run
```
