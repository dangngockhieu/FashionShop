# Fashion Shop Microservices - Tài liệu thiết kế

Dự án : shop thời trang (quần áo, giày có size và màu) xây bằng **Java Spring**. Trọng tâm là **Saga pattern**, **Outbox pattern** và **idempotent consumer**.

## 1. Mục tiêu và phạm vi

### Mục tiêu học

- Giao dịch phân tán qua nhiều service: làm Saga orchestration, sau đó so sánh với choreography.
- Nhất quán dữ liệu: Outbox, idempotent consumer, giao nhận at-least-once.
- Tích hợp với hệ thống bên ngoài không đáng tin: cổng thanh toán thật (webhook, đối soát, hoàn tiền).
- Nghiệp vụ có trạng thái và có tranh chấp: voucher giới hạn lượt dùng, hạng thành viên theo chi tiêu.
- Vận hành: API Gateway, observability, test chịu lỗi, triển khai trên Kubernetes.

### Trong phạm vi

- Duyệt sản phẩm, tìm theo danh mục.
- Đặt đơn nhiều dòng hàng. Mỗi dòng là một SKU (sản phẩm + size + màu).
- Giữ hàng, áp voucher, thanh toán qua cổng thật (sandbox), xác nhận đơn, gửi email.
- Hạng thành viên: tích điểm, chiết khấu theo hạng, đổi điểm lấy giảm giá khi thanh toán, nâng hạng và hạ hạng.
- Hủy đơn ở mọi trạng thái chưa kết thúc: nhả hàng hoặc nhập lại kho, hoàn tiền, trả lại voucher, hoàn điểm đã dùng và trừ lại điểm đã thưởng.

### Ngoài phạm vi (để sau)

- Giao hàng thật, phí vận chuyển, flash sale, gợi ý sản phẩm.
- Dùng nhiều voucher cho một đơn. Hiện tại mỗi đơn tối đa 1 voucher.

### Quyết định và giả định

| Chủ đề | Lựa chọn | Ghi chú |
| --- | --- | --- |
| Tên repo | FashionShop | Monorepo |
| Cổng thanh toán | VNPay, chạy sandbox trước | Làm qua adapter. Đổi sang MoMo, ZaloPay, PayOS hay Stripe không phải sửa Saga |
| Tiền tệ | VND, lưu bằng số nguyên `BIGINT` | Không dùng số thập phân |
| Thứ tự giảm giá | Trừ voucher trước, chiết khấu hạng trên phần còn lại (làm tròn xuống), cuối cùng trừ điểm đổi | Đã chốt |
| Voucher | Mỗi đơn tối đa 1 voucher | Không có cờ `stackable` |
| Nguồn giá | Order gọi REST đồng bộ sang Catalog khi tạo đơn rồi lưu snapshot | Chấp nhận phụ thuộc vào Catalog ở bước tạo đơn |
| Cách tính hạng | Tổng chi tiêu 12 tháng gần nhất của các đơn CONFIRMED | Nâng hạng ngay. Hủy đơn thì hạ ngay. Hạ do hết cửa sổ 12 tháng thì chạy job cuối tháng |
| Điểm thưởng | `1 điểm = 1 VND`, tích theo % giá trị thực trả tùy hạng (làm tròn xuống), hết hạn sau 12 tháng | Dùng điểm trừ trực tiếp khi thanh toán (bước trong Saga); hết hạn ghi bút toán `EXPIRE` |
| Timeout | URL thanh toán 15 phút, timer của Order 20 phút, TTL lưới an toàn ở Inventory, Promotion và Loyalty 60 phút | Chỉ Order quyết định hủy vì quá hạn |
| Webhook đến muộn | Order quyết định: đơn đã CANCELLED mà nhận `PaymentSucceeded` thì gửi `RefundPayment` | Payment không tự hoàn tiền |
| Outbox | Mỗi service chỉ có một poller hoạt động tại một thời điểm, nhờ Postgres advisory lock | Giữ thứ tự message |
| Database | Postgres cho các service nghiệp vụ, MongoDB cho notification | Mỗi service một DB riêng |
| Cấu hình và discovery | Không dùng Config Server và Eureka | Dùng ConfigMap, Secret và DNS của Kubernetes |
| Triển khai | Docker Compose khi dev, Kubernetes (Kustomize, kind) | Manifest nằm trong thư mục `k8s` |

## 2. Kiến trúc tổng thể

```
 Client (Web, Postman)                         Cổng thanh toán (VNPay)
        |                                              |
        | REST + JWT                                   | IPN (webhook)
        v                                              v
 +--------------------------------------------------------------------+
 |  API Gateway: Spring Cloud Gateway, JWT, rate limit (Redis)         |
 +--+---------+---------+---------+---------+---------+---------+-----+
    |         |         |         |         |         |         |
    v         v         v         v         v         v         v
 Identity  Catalog  Inventory   Order    Payment  Promotion  Loyalty     Spring Boot
    |         |     (admin)       |         |         |         |
    |         |<-- REST nội bộ ---|         |         |         |
    |         |         |         |         |         |         |
 identity  catalog  inventory   order    payment  promotion  loyalty     PostgreSQL
   _db       _db       _db       _db       _db       _db       _db
              |         |         |         |         |         |
              +---------+---------+----+----+---------+---------+
                                       |
 +-------------------------------------+------------------------------+
 |                            Apache Kafka                             |
 +-------------------------------------+------------------------------+
                                       |
                                 Notification
                          (MongoDB, MailHog khi dev)
```

Nguyên tắc:

- **Database per service**: không service nào đọc trực tiếp DB của service khác.
- **REST đồng bộ** chỉ dùng cho 3 việc: truy vấn từ client, webhook của cổng thanh toán, và **Order hỏi giá Catalog lúc tạo đơn** (endpoint nội bộ, không mở ra Gateway). **Kafka bất đồng bộ** dùng cho mọi bước trong Saga.
- Orchestrator đặt **trong Order Service** để bớt một thành phần phải vận hành.
- Notification không có API. Inventory chỉ có API admin để nhập kho, mọi nghiệp vụ khác đi qua Kafka.
- Webhook của cổng thanh toán và trang return đi qua Gateway nhưng không cần JWT. Webhook được xác thực bằng chữ ký.
- Identity ký JWT bằng RS256 và công bố JWKS. Gateway kiểm tra JWT. Các service phía sau **cũng kiểm tra lại** chữ ký JWT (Spring Security resource server) để có thêm một lớp bảo vệ.

## 3. Phân chia service

| Service | Trách nhiệm | Dữ liệu sở hữu | Giao tiếp |
| --- | --- | --- | --- |
| api-gateway | Định tuyến, kiểm tra JWT, rate limit, CORS, cho webhook đi qua | Không có | REST tới các service |
| identity-service | Đăng ký, đăng nhập, cấp JWT (có claim `sub`, `email`, `roles`), vai trò USER và ADMIN | users, roles | REST (có thể thay bằng Keycloak) |
| catalog-service | Sản phẩm, danh mục, biến thể (SKU), giá | products, categories, skus | REST công khai và REST nội bộ cho Order. Phát `SkuCreated` |
| inventory-service | Tồn kho theo SKU: giữ hàng, trừ kho, nhả hàng, nhập lại kho | stock\_items, reservations | Kafka (nhận command của Saga), REST cho admin |
| order-service | Tính giá, tạo đơn, quản lý trạng thái, điều phối Saga | orders, order\_items, member\_tiers, saga\_instances | REST và Kafka |
| payment-service | Tạo phiên thanh toán, nhận webhook, đối soát, hoàn tiền | payments, payment\_events, refunds | Kafka và webhook |
| promotion-service | Quản lý voucher, giữ và chốt lượt dùng | vouchers, voucher\_redemptions, voucher\_customer\_usage | Kafka (nhận command của Saga), REST cho admin và để xem trước mức giảm |
| loyalty-service | Hạng thành viên, chi tiêu, điểm thưởng, giữ và trừ điểm khi thanh toán | tiers, member\_accounts, spend\_records, point\_lots, point\_reservations, points\_ledger | Kafka (nhận command của Saga và nghe event của Order), REST cho khách |
| notification-service | Gửi email theo event | notification\_log (MongoDB) | Kafka consumer |

Ghi chú thiết kế:

- **Tách Catalog và Inventory**: giá và mô tả ít thay đổi, còn tồn kho thay đổi liên tục và cần khóa chặt. Hai loại tải khác nhau nên cần scale khác nhau.
- Khi tạo đơn, Order gọi `GET /internal/skus?ids=...` sang Catalog để lấy tên, size, màu, `category_id`, giá và trạng thái của SKU, rồi lưu **snapshot** vào `order_items`. Từ đó về sau không join sang Catalog nữa. Nếu Catalog không phản hồi, `POST /orders` trả `503`.
- **Loyalty tách hai vai trò**: bước **đổi điểm lấy giảm giá** (`ReservePoints`, `CommitPoints`, `ReleasePoints`, `RefundPoints`) nằm **trong Saga** vì ảnh hưởng trực tiếp tới số tiền thanh toán. Còn bước **cộng điểm thưởng và xét hạng** sau khi `CONFIRMED` nằm **ngoài Saga** (lỗi cộng điểm không được làm hủy đơn đã trả tiền, chấp nhận nhất quán cuối cùng và có thể chạy lại).
- **Order giữ bản sao hạng thành viên**: Loyalty phát `MemberTierChanged`, Order lưu vào `member_tiers`. Nhờ vậy Order tính giá mà không cần gọi đồng bộ sang Loyalty. Khách chưa có bản ghi thì mặc định là BRONZE.

## 4. Mô hình dữ liệu

Các bảng dùng chung cấu trúc ở mọi service có Kafka:

- `processed_messages(message_id PK, processed_at)`: dùng cho idempotent consumer.
- `outbox(id BIGSERIAL PK, message_id UUID UNIQUE, topic, message_key, type, payload JSONB, created_at, published_at)`.

### catalog\_db

- `categories(id, name, parent_id)`
- `products(id, name, description, category_id, brand, status, created_at)`
- `skus(id, product_id, sku_code UNIQUE, size, color, price, status)`
- `outbox(...)`

### inventory\_db

- `stock_items(sku_id PK, on_hand, reserved, version)`. Số có thể bán: `available = on_hand - reserved`.
- `reservations(id, order_id UNIQUE, status, expires_at, created_at, updated_at)`. Trạng thái: `RESERVED`, `COMMITTED`, `RELEASED`, `RESTOCKED`.
- `reservation_lines(reservation_id, sku_id, quantity)`
- `processed_messages(...)`, `outbox(...)`

### order\_db

- `orders(id, customer_id, customer_email, idempotency_key, status, cancel_reason, subtotal, voucher_code, voucher_discount, tier_code, tier_discount_percent, tier_discount, points_used, points_discount, total_amount, currency, payment_url, payment_expires_at, created_at, updated_at)`, với ràng buộc `UNIQUE(customer_id, idempotency_key)`.
- `order_items(id, order_id, sku_id, category_id, product_name, size, color, unit_price, quantity)`
- `member_tiers(customer_id PK, tier, discount_percent, version, updated_at)`: bản sao từ Loyalty.
- `saga_instances(id, order_id UNIQUE, current_step, status, deadline_at, payload JSONB, version, updated_at)`. Trạng thái: `RUNNING`, `COMPENSATING`, `COMPLETED`, `FAILED`.
- `processed_messages(...)`, `outbox(...)`

`customer_email` lấy từ claim `email` của JWT lúc tạo đơn. `tier_code` và `tier_discount_percent` là snapshot của hạng tại thời điểm đặt.

### payment\_db

- `payments(id, order_id UNIQUE, gateway, gateway_txn_ref UNIQUE, amount, status, payment_url, expires_at, failure_reason, created_at, updated_at)`. Trạng thái: `PENDING`, `SUCCESS`, `FAILED`, `CANCELLED`, `REFUND_PENDING`, `REFUNDED`, `REFUND_FAILED`.
- `payment_events(id, payment_id, source, raw_payload, signature_valid, received_at)`. Nguồn: `WEBHOOK`, `RETURN`, `RECONCILE`.
- `refunds(id, payment_id UNIQUE, amount, status, attempts, last_error, created_at, updated_at)`
- `processed_messages(...)`, `outbox(...)`

### promotion\_db

- `vouchers(id, code UNIQUE, type, value, max_discount, min_order, starts_at, ends_at, usage_limit, used_count, per_user_limit, min_tier, applicable_category_ids, applicable_sku_ids, status)`
- `voucher_redemptions(id, voucher_id, customer_id, order_id UNIQUE, discount_amount, status, expires_at, created_at, updated_at)`. Trạng thái: `RESERVED`, `COMMITTED`, `RELEASED`, `REVOKED`.
- `voucher_customer_usage(voucher_id, customer_id, used_count, PK(voucher_id, customer_id))`
- `processed_messages(...)`, `outbox(...)`

### loyalty\_db

- `tiers(code PK, rank, min_spend, discount_percent, earn_rate_percent)`. `earn_rate_percent` là % giá trị thực trả được hoàn thành điểm (`1 điểm = 1 VND`).
- `member_accounts(customer_id PK, tier, tier_version, points_balance, spend_12m, tier_updated_at)`
- `spend_records(order_id PK, customer_id, amount, confirmed_at, reversed)`: dùng để tính lại `spend_12m` theo cửa sổ trượt.
- `point_lots(id, customer_id, order_id UNIQUE, points, remaining, expires_at)`: mỗi lô điểm theo từng đơn, dùng để trừ điểm theo thứ tự sắp hết hạn trước (FIFO) và cho điểm hết hạn.
- `point_reservations(id, order_id UNIQUE, customer_id, points, status, expires_at, created_at, updated_at)`. Trạng thái: `RESERVED`, `COMMITTED`, `RELEASED`, `REFUNDED`.
- `points_ledger(id, customer_id, order_id, type, points, balance_after, created_at)`: chỉ ghi thêm, với `UNIQUE(order_id, type)`. Loại: `EARN`, `REVERSE`, `REDEEM`, `REFUND`, `EXPIRE`.
- `processed_messages(...)`, `outbox(...)`

### notification\_db (MongoDB)

- Collection `notification_log` gồm các trường `messageId` (có unique index), `orderId`, `type`, `recipient`, `status` (`PENDING`, `SENT`, `FAILED`), `retryCount`, `lastError`, `sentAt`.
- Idempotent consumer: insert log ở trạng thái `PENDING` trước khi gửi mail. Nếu trùng khóa thì bỏ qua.
- Job retry các bản ghi `PENDING` hoặc `FAILED` có `retryCount < 5`. Nếu service chết ngay sau khi gửi mail mà chưa kịp cập nhật log, khách có thể nhận email trùng. Điều này chấp nhận được.

## 5. Giao tiếp bằng Kafka

### Topic

| Topic | Producer | Consumer | Mục đích |
| --- | --- | --- | --- |
| inventory.commands | order-service | inventory-service | Reserve, release, commit, restock |
| inventory.replies | inventory-service | order-service | Kết quả của từng command |
| promotion.commands | order-service | promotion-service | Reserve, commit, release, revoke voucher |
| promotion.replies | promotion-service | order-service | Kết quả của từng command |
| loyalty.commands | order-service | loyalty-service | Reserve, commit, release, refund điểm đổi |
| loyalty.replies | loyalty-service | order-service | Kết quả của từng command |
| payment.commands | order-service | payment-service | Tạo, hủy phiên thanh toán và hoàn tiền |
| payment.replies | payment-service | order-service | Kết quả thanh toán và hoàn tiền |
| order.events | order-service | notification-service, loyalty-service | OrderConfirmed, OrderCancelled, OrderRejected |
| loyalty.events | loyalty-service | order-service | MemberTierChanged |
| catalog.events | catalog-service | inventory-service | SkuCreated (khởi tạo dòng kho) |
| `<topic>.DLT` | Spring Kafka | Người vận hành | Message lỗi sau khi đã retry hết lượt |

**Khóa partition**: các topic của Saga và `order.events` dùng `orderId`, để mọi message của một đơn nằm cùng một partition và giữ đúng thứ tự. `loyalty.events` dùng `customerId`. `catalog.events` dùng `skuId`.

**Xử lý lỗi ở consumer**: dùng `DefaultErrorHandler` với exponential backoff (3 lần), sau đó đẩy message sang `<topic>.DLT` và bắn cảnh báo. Lỗi nghiệp vụ (hết hàng, voucher không hợp lệ) không phải exception: service trả reply `...Rejected` như bình thường.

### Envelope chung của message

```json
{
  "messageId": "uuid",
  "correlationId": "orderId",
  "type": "ReserveInventory",
  "schemaVersion": 1,
  "occurredAt": "2026-12-01T10:00:00Z",
  "payload": { }
}
```

### Danh sách command, reply, event

Quy tắc: **mọi command đều có reply**, kể cả command bù trừ. Command bù trừ phải idempotent: nếu đã xử lý rồi hoặc không có gì để bù thì vẫn trả reply thành công.

| Loại | Tên | Payload chính |
| --- | --- | --- |
| Command | ReserveInventory | orderId, lines\[{skuId, quantity}\] |
| Command | ReleaseInventory | orderId |
| Command | CommitInventory | orderId |
| Command | RestockInventory | orderId |
| Command | ReserveVoucher | orderId, customerId, tier, voucherCode, subtotal, lines\[{skuId, categoryId, unitPrice, quantity}\] |
| Command | CommitVoucher | orderId |
| Command | ReleaseVoucher | orderId |
| Command | RevokeVoucher | orderId |
| Command | ReservePoints | orderId, customerId, points |
| Command | CommitPoints | orderId |
| Command | ReleasePoints | orderId |
| Command | RefundPoints | orderId |
| Command | CreatePayment | orderId, amount, customerId, returnUrl, expiresAt |
| Command | CancelPayment | orderId, reason (`EXPIRED`, `USER_CANCELLED`) |
| Command | RefundPayment | orderId, amount |
| Reply | InventoryReserved | orderId, reservationId |
| Reply | InventoryRejected | orderId, reason, outOfStockSkus\[\] |
| Reply | InventoryReleased | orderId, reason (`REQUESTED`, `EXPIRED`) |
| Reply | InventoryCommitted | orderId |
| Reply | InventoryCommitFailed | orderId, outOfStockSkus\[\] |
| Reply | InventoryRestocked | orderId |
| Reply | VoucherReserved | orderId, discountAmount |
| Reply | VoucherRejected | orderId, reason |
| Reply | VoucherCommitted | orderId |
| Reply | VoucherReleased | orderId, reason (`REQUESTED`, `EXPIRED`) |
| Reply | VoucherRevoked | orderId |
| Reply | PointsReserved | orderId, points, discountAmount |
| Reply | PointsRejected | orderId, reason |
| Reply | PointsCommitted | orderId |
| Reply | PointsReleased | orderId, reason (`REQUESTED`, `EXPIRED`) |
| Reply | PointsRefunded | orderId, points |
| Reply | PaymentCreated | orderId, paymentId, paymentUrl, expiresAt |
| Reply | PaymentCreationFailed | orderId, reason |
| Reply | PaymentSucceeded | orderId, paymentId, amount |
| Reply | PaymentFailed | orderId, reason |
| Reply | PaymentCancelled | orderId, reason |
| Reply | PaymentRefunded | orderId, refundId, amount |
| Reply | PaymentRefundFailed | orderId, reason |
| Event | OrderConfirmed | orderId, customerId, customerEmail, items, total, confirmedAt |
| Event | OrderCancelled | orderId, customerId, customerEmail, reason, wasConfirmed |
| Event | OrderRejected | orderId, customerId, customerEmail, reason |
| Event | MemberTierChanged | customerId, tier, discountPercent, version |
| Event | SkuCreated | skuId, productId, skuCode |

`InventoryReleased`, `VoucherReleased` và `PointsReleased` với lý do `EXPIRED` là reply **tự phát** khi lưới an toàn TTL nhả giữ chỗ (xem mục 6.4).

## 6. Saga đặt hàng (orchestration)

### 6.1 Tính giá

```
subtotal        = tổng (đơn giá x số lượng) của các dòng hàng (giá lấy từ Catalog)
voucherDiscount = discountAmount do Promotion trả về trong VoucherReserved (bằng 0 nếu không có voucher)
tierDiscount    = floor((subtotal - voucherDiscount) x tierDiscountPercent / 100)
afterTier       = subtotal - voucherDiscount - tierDiscount
pointsToUse     = min(pointsRequested, afterTier)          // 1 điểm = 1 VND
pointsDiscount  = discountAmount do Loyalty trả về trong PointsReserved (bằng 0 nếu không dùng điểm)
total           = afterTier - pointsDiscount               // >= 0
```

- Order **không tự tính voucher**, để không trùng logic với Promotion. Giá trị chính thức là `discountAmount` trong `VoucherReserved`. Promotion bảo đảm giá trị này không vượt `subtotal` và không vượt `max_discount`.
- `tierDiscountPercent` lấy từ `member_tiers` lúc tạo đơn và lưu snapshot vào `orders`.
- Sau khi có `VoucherReserved` (hoặc ngay sau `InventoryReserved` nếu không có voucher), Order tính `tierDiscount` và `afterTier`, kẹp `pointsToUse <= afterTier`, rồi gửi `ReservePoints` nếu `pointsToUse > 0`.
- Sau khi có `PointsReserved` (hoặc ngay lập tức nếu không dùng điểm), Order tính `total`:
  - Nếu `total > 0`: gửi `CreatePayment`.
  - Nếu `total == 0` (điểm + giảm giá phủ 100% đơn): **bỏ qua bước thanh toán**, chuyển thẳng sang `PAID` để gửi các lệnh commit (`CommitInventory`, `CommitVoucher`, `CommitPoints`).
- Muốn xem trước mức giảm thì client gọi `POST /vouchers/validate`. API này không giữ lượt.

### 6.2 Trạng thái đơn và bước Saga

Trạng thái mà khách nhìn thấy (`orders.status`):

| Trạng thái | Ý nghĩa |
| --- | --- |
| PENDING | Saga đang giữ hàng, giữ voucher, giữ điểm, tạo phiên thanh toán |
| AWAITING\_PAYMENT | Đã có `paymentUrl`, đang chờ khách trả tiền |
| PAID | Đã nhận tiền (hoặc `total == 0`), đang chốt kho, chốt voucher và chốt điểm |
| CONFIRMED | Hoàn tất |
| CANCELLING | Đang bù trừ sau khi có yêu cầu hủy, quá hạn hoặc thanh toán thất bại |
| CANCELLED | Đã hủy, mọi thứ đã được bù trừ |
| REJECTED | Bị từ chối trước khi tới bước thanh toán (hết hàng, voucher không hợp lệ, không đủ điểm, không tạo được phiên thanh toán) |
| REQUIRES\_ATTENTION | Hoàn tiền thất bại sau khi đã retry hết lượt, cần admin xử lý tay |

Bước nội bộ của Saga (`saga_instances.current_step`): `RESERVING_INVENTORY`, `RESERVING_VOUCHER`, `RESERVING_POINTS`, `CREATING_PAYMENT`, `AWAITING_PAYMENT`, `COMMITTING`, `COMPENSATING`, `DONE`.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> REJECTED: InventoryRejected / VoucherRejected / PointsRejected / PaymentCreationFailed (sau khi nhả phần đã giữ)
    PENDING --> AWAITING_PAYMENT: PaymentCreated
    PENDING --> PAID: total == 0 (sau khi giữ xong hàng, voucher, điểm)
    PENDING --> CANCELLING: Khách hủy
    AWAITING_PAYMENT --> PAID: PaymentSucceeded
    AWAITING_PAYMENT --> CANCELLING: PaymentFailed / Timer 20 phút / Khách hủy / Nhả do TTL
    PAID --> CONFIRMED: InventoryCommitted + VoucherCommitted + PointsCommitted
    PAID --> CANCELLING: InventoryCommitFailed
    CONFIRMED --> CANCELLING: Khách hủy
    CANCELLING --> CANCELLED: Đã nhận đủ reply bù trừ
    CANCELLING --> REQUIRES_ATTENTION: PaymentRefundFailed
    CANCELLED --> CANCELLED: PaymentSucceeded muộn, gửi RefundPayment
    CANCELLED --> REQUIRES_ATTENTION: PaymentRefundFailed
```

Quy tắc:

- Mọi chuyển trạng thái đều đi qua **một hàm duy nhất** để kiểm tra chuyển có hợp lệ không. Hàm này cập nhật `orders`, `saga_instances` và ghi `outbox` trong cùng một transaction, dùng optimistic lock qua `saga_instances.version`.
- Reply đến khi trạng thái hiện tại không chờ reply đó (đến muộn hoặc bị trùng) thì ghi log và bỏ qua. Ngoại lệ duy nhất là `PaymentSucceeded`: nếu đơn đang ở CANCELLING hoặc CANCELLED thì phải gửi `RefundPayment`.

### 6.3 Luồng thành công

```
Client -> Order: POST /orders {items, voucherCode?, pointsToUse?} + Idempotency-Key
Order  -> Catalog (REST nội bộ): lấy giá và snapshot SKU, tính subtotal, lấy hạng từ member_tiers
Order:   lưu order PENDING + saga RUNNING + outbox ReserveInventory (cùng 1 transaction), trả 202
Order  -> Inventory: ReserveInventory           -> InventoryReserved
Order  -> Promotion: ReserveVoucher             -> VoucherReserved (bỏ qua nếu không có voucher)
Order:   tính tierDiscount, afterTier, kẹp pointsToUse <= afterTier
Order  -> Loyalty:   ReservePoints              -> PointsReserved (bỏ qua nếu pointsToUse == 0)
Order:   tính total = afterTier - pointsDiscount
         - nếu total > 0: gửi CreatePayment (expiresAt = now + 15 phút) -> PaymentCreated + paymentUrl
           Order: AWAITING_PAYMENT, deadline_at = now + 20 phút. Client nhận paymentUrl khi poll
           ... khách thanh toán tại cổng, cổng gọi IPN về Payment ...
           Payment -> Order: PaymentSucceeded   (nguồn sự thật là IPN hoặc đối soát)
         - nếu total == 0: bỏ qua thanh toán, chuyển thẳng sang PAID
Order:   PAID
Order  -> Inventory: CommitInventory            -> InventoryCommitted
Order  -> Promotion: CommitVoucher              -> VoucherCommitted (bỏ qua nếu không có voucher)
Order  -> Loyalty:   CommitPoints               -> PointsCommitted (bỏ qua nếu không dùng điểm)
Order:   CONFIRMED, phát OrderConfirmed
Loyalty: cộng điểm thưởng (theo total thực trả), cộng chi tiêu, xét lại hạng, phát MemberTierChanged nếu đổi hạng
Notification: gửi email xác nhận
```

`PaymentSucceeded` (hoặc `total == 0`) là **điểm không quay lại** (pivot) của Saga. Các bước sau đó (commit) chỉ được retry cho tới khi xong, không bù trừ. Trường hợp duy nhất phải bù là khi kho thực sự không còn hàng (`InventoryCommitFailed`, xem mục 6.4).

### 6.4 Timeout

Chỉ orchestrator được **quyết định hủy vì quá hạn**. Các service khác chỉ có TTL dài làm lưới an toàn.

| Mốc | Giá trị | Ai giữ | Khi hết hạn |
| --- | --- | --- | --- |
| Hạn URL thanh toán (`vnp_ExpireDate`) | 15 phút | VNPay | Cổng không nhận thanh toán nữa |
| Timer của Saga (`saga_instances.deadline_at`) | 20 phút | Order | Chuyển sang CANCELLING, gửi `CancelPayment(EXPIRED)` |
| TTL của reservation, voucher redemption và point reservation | 60 phút | Inventory, Promotion, Loyalty | Nhả giữ chỗ, gửi `InventoryReleased`, `VoucherReleased` hoặc `PointsReleased` với lý do `EXPIRED` |

- Timer của Order là một job `@Scheduled` quét `saga_instances` có `deadline_at < now()`, dùng `FOR UPDATE SKIP LOCKED` để nhiều replica của Order chạy cùng lúc mà không giẫm lên nhau.
- Khi nhận `CancelPayment`, Payment **truy vấn cổng một lần cuối** trước khi đóng phiên. Nếu cổng báo đã trả tiền thì Payment phát `PaymentSucceeded`. Đơn lúc này đang CANCELLING nên sẽ bị hoàn tiền (theo quy tắc ở mục 6.2). Nếu chưa trả tiền thì Payment chuyển sang `CANCELLED` và phát `PaymentCancelled`.
- Nếu Order nhận `InventoryReleased(EXPIRED)`, `VoucherReleased(EXPIRED)` hoặc `PointsReleased(EXPIRED)` khi đơn chưa kết thúc (ví dụ Order chết quá lâu), Order chuyển đơn sang CANCELLING.
- Nếu `CommitInventory` đến khi reservation đã ở trạng thái `RELEASED`, Inventory **thử giữ lại hàng rồi trừ kho luôn** bằng update có điều kiện. Còn hàng thì trả `InventoryCommitted`, hết hàng thì trả `InventoryCommitFailed`.
- Nếu `CommitVoucher` đến khi redemption đã ở trạng thái `RELEASED`, Promotion vẫn ghi nhận lượt dùng (không kiểm tra giới hạn) và bắn cảnh báo. Lý do: khách đã trả tiền theo giá có voucher. Chấp nhận trường hợp hiếm là voucher bị vượt lượt.
- Nếu `CommitPoints` đến khi `point_reservations` đã ở trạng thái `RELEASED`, Loyalty thử trừ lại `points_balance` (nếu không đủ vẫn trừ về tối thiểu 0, ghi `REDEEM` và bắn cảnh báo) để không hủy một đơn đã thu tiền.

### 6.5 Luồng lỗi và bù trừ

| Tình huống | Hành động bù trừ | Trạng thái cuối |
| --- | --- | --- |
| Hết hàng một phần (2/3 dòng đủ) | Inventory tự rollback toàn bộ reservation và trả `InventoryRejected`. Không cần bù gì thêm | REJECTED |
| Voucher không hợp lệ hoặc hết lượt | `ReleaseInventory` | REJECTED |
| Không đủ điểm để đổi (`PointsRejected`) | `ReleaseVoucher`, `ReleaseInventory` | REJECTED |
| Không tạo được phiên thanh toán | `ReleasePoints`, `ReleaseVoucher`, `ReleaseInventory` | REJECTED |
| Khách hủy khi đơn đang PENDING | Nhả những gì đã giữ (`ReleasePoints`, `ReleaseVoucher`, `ReleaseInventory`). Nếu đã gửi `CreatePayment` thì gửi thêm `CancelPayment(USER_CANCELLED)` | CANCELLED |
| Thanh toán thất bại tại cổng | `ReleasePoints`, `ReleaseVoucher`, `ReleaseInventory` | CANCELLED |
| Quá hạn 20 phút hoặc khách hủy khi AWAITING\_PAYMENT | `CancelPayment`, chờ `PaymentCancelled`, rồi `ReleasePoints`, `ReleaseVoucher`, `ReleaseInventory` | CANCELLED |
| Tiền về khi đơn đang CANCELLING hoặc đã CANCELLED | Order gửi `RefundPayment` | CANCELLED |
| Đã trả tiền nhưng hết hàng lúc commit (`InventoryCommitFailed`) | `RefundPayment` (nếu `total > 0`), `ReleasePoints`, `ReleaseVoucher` | CANCELLED |
| Khách hủy đơn đã CONFIRMED | `RefundPayment` (nếu `total > 0`), `RefundPoints` (hoàn điểm đã đổi), `RevokeVoucher` (trả lượt), `RestockInventory`. Loyalty trừ lại điểm đã thưởng khi nhận `OrderCancelled(wasConfirmed=true)` | CANCELLED |
| Hoàn tiền thất bại sau khi retry hết lượt | Ghi cảnh báo, chờ admin xử lý tay | REQUIRES\_ATTENTION |

Ngữ nghĩa ở Inventory:

- `ReleaseInventory` áp dụng cho reservation ở trạng thái `RESERVED`: `reserved -= q`, chuyển sang `RELEASED`.
- `CommitInventory`: `on_hand -= q`, `reserved -= q`, chuyển sang `COMMITTED`.
- `RestockInventory` áp dụng cho reservation ở trạng thái `COMMITTED`: `on_hand += q`, chuyển sang `RESTOCKED`.
- Gọi lặp lại hoặc gọi khi không có gì để làm thì vẫn trả reply thành công.

## 7. Outbox và Idempotency

### Outbox (phía gửi)

Vấn đề: ghi DB xong nhưng gửi Kafka lỗi (hoặc ngược lại) làm hai bên lệch dữ liệu.

Giải pháp:

1. Trong **một transaction**: cập nhật bảng nghiệp vụ và insert vào bảng `outbox`.
2. Một tiến trình riêng đọc `outbox` theo thứ tự `id`, publish lên Kafka (chờ ack), rồi đánh dấu `published_at`.
3. **Mỗi service chỉ có một poller hoạt động**: mỗi vòng quét, poller gọi `pg_try_advisory_lock(<id của service>)`, chỉ replica nào lấy được lock mới publish. Cách này giữ thứ tự message của cùng một `orderId`. Nếu nhiều poller cùng chạy với `SKIP LOCKED`, hai message của một đơn có thể bị gửi đảo thứ tự.
4. Job dọn các bản ghi đã publish quá 7 ngày.
5. Có hai cách triển khai để so sánh: **poller tự viết** (làm trước để hiểu bản chất) và **Debezium CDC**.

Kết quả: gửi theo kiểu **at-least-once**, nghĩa là có thể gửi trùng.

### Idempotent consumer (phía nhận)

- Mỗi message có một `messageId`. Trước khi xử lý, consumer insert `messageId` vào `processed_messages` (khóa chính). Nếu trùng khóa thì message đã được xử lý rồi, bỏ qua.
- Lệnh insert này nằm **cùng transaction** với thay đổi nghiệp vụ và với việc ghi outbox cho reply.
- Ngoài ra, bản thân thao tác nghiệp vụ nên idempotent: `payments.order_id UNIQUE` để không tạo hai phiên thanh toán, `reservations.order_id UNIQUE`, `voucher_redemptions.order_id UNIQUE`, `points_ledger UNIQUE(order_id, type)` để không cộng điểm hai lần.

### Idempotency ở API tạo đơn

- `POST /orders` bắt buộc có header `Idempotency-Key`, lưu vào `orders.idempotency_key` với ràng buộc `UNIQUE(customer_id, idempotency_key)`.
- Gửi lại cùng key thì trả về đơn đã tạo (`202` với cùng `orderId`), không tạo đơn mới.

### Chống oversell ở Inventory

- Cập nhật có điều kiện: `UPDATE stock_items SET reserved = reserved + :q WHERE sku_id = :id AND on_hand - reserved >= :q`. Nếu số dòng bị ảnh hưởng bằng 0 thì SKU đã hết hàng.
- Tất cả các dòng của một đơn được xử lý trong một transaction. Chỉ cần một dòng thất bại là rollback toàn bộ.
- Cách khác: dùng cột `version` (optimistic locking) và retry.

## 8. Thanh toán thật (payment-service)

Nguyên tắc: **IPN (webhook) và đối soát mới là nguồn sự thật**. Return URL trên trình duyệt chỉ để hiển thị cho khách, vì nó có thể bị giả mạo hoặc khách đóng tab trước khi tới.

1. **`CreatePayment`**: tạo bản ghi `payments` ở trạng thái `PENDING`, sinh `gateway_txn_ref` duy nhất, đặt `vnp_ExpireDate = expiresAt`, tạo URL thanh toán có ký HMAC, rồi trả `PaymentCreated`. Nếu lỗi cấu hình hoặc lỗi gọi cổng thì trả `PaymentCreationFailed`.
2. **IPN** tại `/payments/webhook/{provider}`: công khai, không cần JWT. Endpoint nhận cả GET và POST, vì **VNPay gọi IPN bằng HTTP GET kèm query string**. Các bước xử lý theo đúng thứ tự:
   1. Kiểm tra chữ ký: sắp xếp tham số theo bảng chữ cái, bỏ `vnp_SecureHash`, tính HMAC-SHA512 với `vnp_HashSecret`. Sai thì trả `97`.
   2. Tìm payment theo `vnp_TxnRef`. Không thấy thì trả `01`.
   3. Kiểm tra số tiền: `vnp_Amount` phải bằng `amount x 100`. Lệch thì trả `04`.
   4. Kiểm tra idempotency: payment đã ở trạng thái cuối thì trả `02`, không xử lý lại.
   5. Đổi trạng thái theo `vnp_ResponseCode` và ghi outbox `PaymentSucceeded` hoặc `PaymentFailed` trong cùng transaction. Xong thì trả `{"RspCode":"00","Message":"Confirm Success"}`.
   6. Lỗi không xác định thì trả `99` để VNPay gọi lại.
3. **Payment đã CANCELLED mà IPN báo thành công**: vẫn ghi nhận `SUCCESS` (vì đây là sự thật từ cổng) và phát `PaymentSucceeded`. Order sẽ quyết định hoàn tiền.
4. **Đối soát (reconciliation)**: job quét các payment `PENDING` quá 5 phút, gọi API truy vấn giao dịch của cổng (`querydr`) để chốt trạng thái, phòng khi IPN bị mất. Khi nhận `CancelPayment`, Payment cũng truy vấn cổng một lần như vậy.
5. **Hoàn tiền**: gọi API hoàn tiền của cổng. Trạng thái đi từ `REFUND_PENDING` sang `REFUNDED`. Lỗi thì retry với backoff (tối đa 5 lần), sau đó chuyển sang `REFUND_FAILED` và phát `PaymentRefundFailed`.
6. Mọi callback (IPN, return, đối soát) đều được ghi vào `payment_events` để điều tra và kiểm toán, kể cả callback sai chữ ký.
7. Khóa bí mật của cổng (`vnp_TmnCode`, `vnp_HashSecret`) để trong Kubernetes Secret, tuyệt đối không commit lên repo.
8. Khi chạy local, cổng cần một địa chỉ công khai để gọi IPN: dùng ngrok hoặc cloudflared trỏ vào api-gateway, rồi khai báo IPN URL trong trang quản trị sandbox của VNPay.
9. Thiết kế qua **adapter**: interface `PaymentGateway` (`createPaymentUrl`, `verifyCallback`, `query`, `refund`), mỗi cổng một lớp cài đặt. Đổi cổng không ảnh hưởng tới Saga.

## 9. Voucher (promotion-service)

| Thuộc tính | Giá trị |
| --- | --- |
| Loại | `PERCENT` (có trần giảm tối đa `max_discount`), `FIXED` |
| Điều kiện | Đơn tối thiểu (tính trên `subtotal`), thời gian hiệu lực, danh mục hoặc SKU áp dụng, hạng tối thiểu (`min_tier`) |
| Giới hạn | Tổng số lượt (`usage_limit`), số lượt mỗi khách (`per_user_limit`) |
| Cộng dồn | Không. Mỗi đơn tối đa 1 voucher |

- Nếu voucher giới hạn theo danh mục hoặc SKU, mức giảm chỉ tính trên các dòng phù hợp, dựa vào `categoryId` và `skuId` trong `lines`.
- `min_tier` được kiểm tra bằng trường `tier` trong `ReserveVoucher`. Promotion không gọi sang Loyalty.
- Voucher miễn phí vận chuyển để sau, khi hệ thống có phí vận chuyển.

Chống vượt lượt khi nhiều người cùng dùng một voucher. Hai lệnh dưới đây chạy trong cùng một transaction. Lệnh nào ảnh hưởng 0 dòng thì rollback và trả `VoucherRejected`:

```sql
-- Tổng số lượt
UPDATE vouchers SET used_count = used_count + 1
 WHERE id = :id AND used_count < usage_limit;

-- Số lượt của từng khách
INSERT INTO voucher_customer_usage (voucher_id, customer_id, used_count)
VALUES (:id, :customerId, 1)
ON CONFLICT (voucher_id, customer_id) DO UPDATE
   SET used_count = voucher_customer_usage.used_count + 1
 WHERE voucher_customer_usage.used_count < :perUserLimit;
```

- `ReleaseVoucher` và `RevokeVoucher` giảm cả hai bộ đếm. Release áp dụng cho redemption `RESERVED`, revoke áp dụng cho redemption `COMMITTED`.
- Job lưới an toàn quét các redemption `RESERVED` quá TTL 60 phút để trả lượt và gửi `VoucherReleased(EXPIRED)`.

## 10. Hạng thành viên và điểm thưởng (loyalty-service)

Quy ước: **`1 điểm = 1 VND`**. Khi đơn hoàn tất, khách nhận điểm thưởng bằng một tỷ lệ % giá trị thực trả (`total`) tùy theo hạng (ví dụ 1% với hạng BRONZE).

Ví dụ cấu hình hạng (có thể chỉnh trong bảng `tiers`):

| Hạng | Chi tiêu 12 tháng từ (VND) | Chiết khấu trực tiếp | Hoàn điểm (% giá trị thực trả) |
| --- | --- | --- | --- |
| BRONZE | 0 | 0% | 1% |
| SILVER | 3.000.000 | 3% | 1,2% |
| GOLD | 10.000.000 | 5% | 1,5% |
| PLATINUM | 25.000.000 | 8% | 2% |

Quy tắc tích điểm và xét hạng (ngoài Saga):

- **Tích điểm**: `points = floor(total x earn_rate_percent / 100)`, làm tròn xuống số nguyên. Chỉ tính trên `total` (phần tiền thực trả sau khi trừ voucher, chiết khấu hạng và điểm đổi). Mỗi đơn có `points > 0` tạo một `point_lots` có hạn 12 tháng.
- **Nhận `OrderConfirmed`**: ghi `spend_records` (theo `total`), tạo lô điểm, ghi `EARN`, tính lại `spend_12m` rồi xét hạng. Đủ ngưỡng thì **nâng hạng ngay**.
- **Nhận `OrderCancelled` với `wasConfirmed=true`**: đánh dấu `spend_records.reversed`, trừ phần điểm còn lại của lô đã thưởng (ghi `REVERSE`), tính lại `spend_12m` rồi **hạ hạng ngay** nếu tụt dưới ngưỡng. Mục đích là chặn kiểu "mua để lên hạng rồi hủy". Nếu `wasConfirmed=false` thì bỏ qua.
- **Job cuối tháng**:
  - Tính lại `spend_12m` theo cửa sổ 12 tháng trượt và hạ hạng nếu cần. Khách không bị hạ hạng giữa tháng chỉ vì đơn cũ trôi ra khỏi cửa sổ.
  - Cho các lô điểm quá hạn hết hạn: ghi `EXPIRE` với số điểm `remaining`, trừ `points_balance`, rồi đưa `remaining` về 0.
- Mỗi lần đổi hạng thì tăng `tier_version` và phát `MemberTierChanged`. Order chỉ áp dụng bản tin có `version` lớn hơn bản đang giữ, để bỏ qua bản tin cũ hoặc bị trùng.

Quy tắc đổi điểm khi thanh toán (trong Saga):

- **`ReservePoints`**: chống trừ âm điểm khi một khách đặt hai đơn song song bằng cập nhật có điều kiện:

```sql
UPDATE member_accounts
   SET points_balance = points_balance - :points
 WHERE customer_id = :customerId AND points_balance >= :points;
```

  Số dòng bị ảnh hưởng bằng 0 nghĩa là không đủ điểm → trả `PointsRejected`. Thành công thì tạo `point_reservations` ở trạng thái `RESERVED` (TTL 60 phút) và trả `PointsReserved(points, discountAmount = points)`.
- **`CommitPoints`**: chuyển `point_reservations` sang `COMMITTED`, trừ dần `remaining` ở các `point_lots` sắp hết hạn trước (FIFO), và ghi bút toán `REDEEM` vào `points_ledger`.
- **`ReleasePoints`** (trước `CONFIRMED`) và **`RefundPoints`** (hủy đơn đã `CONFIRMED`): cộng trả `points_balance`, chuyển trạng thái sang `RELEASED` hoặc `REFUNDED`. Với `RefundPoints`, tạo lại lô điểm mới (hạn 12 tháng) và ghi bút toán `REFUND`.
- Job lưới an toàn quét `point_reservations` ở trạng thái `RESERVED` quá 60 phút để trả lại `points_balance` và phát `PointsReleased(EXPIRED)`.

## 11. API chính (qua Gateway)

| Method | Path | Service | Mô tả |
| --- | --- | --- | --- |
| POST | /auth/register, /auth/login | identity | Đăng ký, đăng nhập, nhận JWT. Công khai |
| GET | /.well-known/jwks.json | identity | Public key để kiểm tra JWT |
| GET | /products?category=&q=&cursor= | catalog | Danh sách sản phẩm, phân trang bằng cursor. Công khai |
| GET | /products/{id} | catalog | Chi tiết sản phẩm và các SKU. Công khai |
| POST | /admin/products | catalog | Tạo sản phẩm và SKU (ADMIN) |
| PUT | /admin/stock/{skuId} | inventory | Nhập kho (ADMIN) |
| POST | /admin/vouchers | promotion | Tạo, sửa, khóa voucher (ADMIN) |
| POST | /vouchers/validate | promotion | Xem trước mức giảm cho giỏ hàng, không giữ lượt |
| POST | /orders | order | Tạo đơn, nhận `voucherCode?`, `pointsToUse?`. Bắt buộc header `Idempotency-Key` |
| GET | /orders/{id} | order | Xem trạng thái đơn. Có `paymentUrl` khi AWAITING\_PAYMENT |
| POST | /orders/{id}/cancel | order | Yêu cầu hủy khi đơn đang PENDING, AWAITING\_PAYMENT hoặc CONFIRMED |
| GET | /me/membership | loyalty | Hạng, chi tiêu và điểm hiện tại |
| GET | /me/points | loyalty | Lịch sử điểm |
| GET, POST | /payments/webhook/{provider} | payment | IPN của cổng. Công khai, xác thực bằng chữ ký |
| GET | /payments/return | payment | Trang trình duyệt quay về, chỉ để hiển thị. Công khai |

Endpoint nội bộ (không định tuyến qua Gateway, chỉ gọi được trong cluster):

| Method | Path | Service | Mô tả |
| --- | --- | --- | --- |
| GET | /internal/skus?ids= | catalog | Order lấy giá và snapshot SKU khi tạo đơn |

Lưu ý:

- `POST /orders` trả `202 Accepted` kèm `orderId` và trạng thái `PENDING`. Saga chạy bất đồng bộ, nên client poll `GET /orders/{id}` cho tới khi đơn sang `AWAITING_PAYMENT` (có `paymentUrl`) rồi chuyển khách sang cổng thanh toán. Nếu đơn sang `REJECTED` thì hiển thị lý do.
- `POST /orders/{id}/cancel` trả `202`. Đơn ở trạng thái khác các trạng thái cho phép thì trả `409`.
- Trước khi có Identity và Gateway (tuần 1 đến 7), service đọc `X-Customer-Id` và `X-Customer-Email` từ header để test.

## 12. Cấu trúc thư mục dự án

Dùng **monorepo** để dễ học và chạy được cả hệ thống bằng một lệnh.

```
FashionShop/
├── docs/
│   ├── FashionShop_Microservices_Architecture.md
│   ├── adr/
│   │   ├── 0001-orchestration-vs-choreography.md
│   │   ├── 0002-outbox-poller-vs-debezium.md
│   │   └── 0003-database-per-service.md
│   └── diagrams/
├── libs/
│   ├── common-messaging/        # envelope, outbox, idempotent consumer dùng chung
│   └── common-web/              # exception handler, định dạng lỗi, correlation id
├── services/
│   ├── api-gateway/
│   ├── identity-service/
│   ├── catalog-service/
│   ├── inventory-service/
│   ├── order-service/
│   │   └── src/main/java/com/fashionshop/order/
│   │       ├── api/             # controller, DTO
│   │       ├── client/          # CatalogClient (REST nội bộ)
│   │       ├── domain/          # Order, OrderItem, OrderStatus, MemberTier
│   │       ├── pricing/         # tính subtotal, chiết khấu hạng, total
│   │       ├── saga/            # OrderSagaOrchestrator, các bước, timer
│   │       ├── messaging/       # producer cho command, consumer cho reply
│   │       ├── outbox/          # entity, poller
│   │       └── repository/
│   ├── payment-service/
│   │   └── src/main/java/com/fashionshop/payment/
│   │       ├── api/             # controller cho webhook và return
│   │       ├── gateway/         # PaymentGateway, VnpayGateway
│   │       ├── reconcile/       # job đối soát
│   │       ├── refund/          # hoàn tiền và retry
│   │       ├── domain/, messaging/, outbox/
│   ├── promotion-service/
│   ├── loyalty-service/
│   └── notification-service/
├── infra/
│   ├── docker-compose.yml       # postgres x7, mongo, redis, kafka, kafka-ui, mailhog, prometheus, grafana, zipkin
│   ├── prometheus/prometheus.yml
│   └── grafana/
├── k8s/
│   ├── base/                    # apps, infra, ingress, secrets (dev)
│   ├── overlays/dev/
│   ├── overlays/prod/
│   ├── kind-config.yaml
│   ├── Dockerfile.template
│   └── Makefile
├── tests/
│   └── e2e/                     # kịch bản chịu lỗi (kill service, gửi trùng)
├── pom.xml                      # parent POM
└── README.md
```

Gợi ý: lúc đầu có thể **copy code** của `common-messaging` sang từng service. Khi đã hiểu rõ rồi mới tách thành thư viện, để tránh trừu tượng hóa quá sớm.

## 13. Hạ tầng và công nghệ

| Thành phần | Công nghệ |
| --- | --- |
| Ngôn ngữ, framework | Java 21, Spring Boot 3.x |
| Gateway | Spring Cloud Gateway, Spring Security (JWT RS256), Redis cho rate limit |
| Messaging | Apache Kafka, Spring Kafka (`DefaultErrorHandler` và DLT) |
| Database | PostgreSQL (mỗi service một DB), Flyway migration. MongoDB cho notification |
| Gọi REST nội bộ | Spring `RestClient`, timeout ngắn, Resilience4j (retry, circuit breaker) |
| Thanh toán | VNPay sandbox qua adapter. Dùng ngrok hoặc cloudflared để nhận IPN khi chạy local |
| Orchestration | State machine tự viết (sau đó thử Temporal để so sánh) |
| Observability | Micrometer, Prometheus, Grafana, OpenTelemetry + Zipkin |
| Test | JUnit 5, Testcontainers (Postgres, Kafka, MongoDB), Spring Cloud Contract |
| Môi trường | Docker Compose khi dev. Kubernetes bằng Kustomize, chạy local với kind |
| Cấu hình | ConfigMap, Secret, biến môi trường. Không dùng Config Server và Eureka |
| Công cụ dev | Kafka UI, MailHog |

Ghi chú Kubernetes: bộ manifest trong thư mục `k8s` cần có đủ promotion-service và loyalty-service (mỗi service một Postgres, một Deployment, một Service), các topic `promotion.*`, `loyalty.*` và `*.DLT`, Secret cho khóa cổng thanh toán, và đường dẫn webhook trên Ingress. Endpoint `/internal/**` không được mở ra Ingress.

## 14. Chiến lược test

- **Unit test**: state machine (mọi chuyển trạng thái hợp lệ và không hợp lệ), tính giá, logic reserve ở Inventory, quy tắc tính voucher, quy tắc xét hạng và tính điểm.
- **Integration test** với Testcontainers: một service chạy cùng Postgres (hoặc Mongo) và Kafka thật.
- **Contract test**: schema của command và reply giữa Order với Inventory, Promotion và Payment, cùng API nội bộ của Catalog.
- **Test chịu lỗi (quan trọng nhất)**:
  - Kill Payment Service giữa Saga rồi bật lại: đơn phải tự hoàn tất hoặc bị hủy đúng cách.
  - Gửi trùng một message nhiều lần: kết quả không bị nhân đôi.
  - Hai khách cùng mua một SKU chỉ còn 1 cái: chỉ một người thành công.
  - Hai khách cùng dùng một voucher còn 1 lượt: chỉ một người thành công. Một khách đặt hai đơn song song với voucher `per_user_limit = 1`: chỉ một đơn được giảm.
  - Một khách đặt hai đơn song song cùng dùng hết số dư điểm: chỉ một đơn giữ được điểm, đơn còn lại `REJECTED`, số dư không bị âm.
  - Đơn có `total == 0` (điểm + giảm giá phủ 100%): bỏ qua cổng thanh toán, xác nhận thẳng `CONFIRMED`.
  - Kafka tạm thời down: outbox giữ message và gửi lại khi Kafka sống lại, đúng thứ tự.
  - Webhook gửi trùng nhiều lần: đơn chỉ CONFIRMED một lần.
  - Webhook sai chữ ký hoặc sai số tiền: bị từ chối với mã `97` hoặc `04`, và được ghi vào `payment_events`.
  - Khách đóng tab, không vào return URL: đơn vẫn được xác nhận đúng nhờ IPN hoặc đối soát.
  - Mất webhook: job đối soát chốt đúng trạng thái.
  - Tiền về sau khi đơn đã hết hạn: hệ thống tự hoàn tiền.
  - Commit thất bại vì reservation đã bị nhả do TTL và kho hết hàng: hoàn tiền, đơn CANCELLED.
  - Hủy đơn ở PENDING, ở AWAITING\_PAYMENT và ở CONFIRMED: bù trừ đúng ở từng trường hợp.
  - Hủy đơn đã CONFIRMED: trả lại voucher, trừ lại điểm, tính lại hạng và hạ ngay nếu tụt ngưỡng.
  - Hoàn tiền lỗi liên tục: đơn chuyển sang REQUIRES\_ATTENTION.
  - Gửi `POST /orders` hai lần với cùng `Idempotency-Key`: chỉ tạo một đơn.
  - Catalog down khi tạo đơn: trả `503`, không tạo đơn rác.
  - Xóa pod (`kubectl delete pod`) giữa Saga: đơn vẫn đi đúng hướng sau khi pod mới lên.

## 15. Lộ trình 8 tuần

Test chịu lỗi được làm ngay trong tuần làm tính năng tương ứng, không dồn vào một tuần.

| Tuần | Công việc | Test chịu lỗi | Kết quả |
| --- | --- | --- | --- |
| 1 | Catalog, Inventory, Order, Payment giả lập, gọi nhau bằng REST đồng bộ, chưa có Saga | Hai khách mua SKU còn 1 cái | Thấy rõ lỗi: trừ kho xong nhưng thanh toán thất bại |
| 2 | Thêm Kafka, làm Saga kiểu **choreography** | Gửi trùng message (để thấy lỗi) | Hiểu event-driven và điểm yếu khi luồng khó theo dõi |
| 3 | Thêm **Outbox** (poller đơn với advisory lock) và **idempotent consumer** | Gửi trùng, Kafka down | Hết lệch dữ liệu khi gửi lỗi hoặc gửi trùng |
| 4 | Chuyển sang **orchestration** (state machine, timer, đủ bộ reply), thêm Notification (MongoDB), ADR so sánh hai cách | Kill service giữa Saga, hủy ở PENDING | Saga hoàn chỉnh với thanh toán giả lập |
| 5 | Thanh toán thật bằng VNPay sandbox: tạo phiên, IPN, đối soát, hoàn tiền, `CancelPayment` | Webhook trùng, sai chữ ký, mất webhook, tiền về muộn, hoàn tiền lỗi | Đơn đi qua cổng thật |
| 6 | promotion-service và bước ReserveVoucher trong Saga | Tranh chấp voucher, vượt `per_user_limit` | Voucher dùng đúng, không vượt lượt |
| 7 | loyalty-service: tích điểm theo %, hạng thành viên, bản sao hạng ở Order, và bước `ReservePoints` trong Saga | Tranh chấp dùng điểm (2 đơn song song), đơn `total == 0`, hủy đơn CONFIRMED (hoàn điểm đã dùng, trừ điểm thưởng, hạ hạng) | Chiết khấu theo hạng, đổi điểm khi thanh toán, nâng và hạ hạng |
| 8 | Identity và Gateway (JWT, rate limit), tracing và metrics, đóng gói lên Kubernetes bằng Kustomize, chạy kind | Xóa pod giữa Saga, chạy lại toàn bộ bộ test trên cluster | Hệ thống chạy trên k8s, có quan sát đầy đủ |

## 16. ADR cần viết

1. Orchestration hay choreography, và vì sao chọn.
2. Outbox poller hay Debezium. Vì sao chỉ cho một poller hoạt động (advisory lock).
3. Database per service và hệ quả (không join được, phải lưu snapshot).
4. Ai sở hữu timeout: timer của orchestrator và TTL lưới an toàn ở participant (15 / 20 / 60 phút).
5. Cách đảm bảo thứ tự message (khóa partition theo `orderId`).
6. IPN hay return URL là nguồn sự thật thanh toán. Order quyết định hoàn tiền khi tiền về muộn.
7. Loyalty tách hai vai trò: đổi điểm nằm trong Saga, tích điểm và xét hạng nằm ngoài Saga.
8. Cách tính hạng thành viên: 12 tháng trượt, hạ ngay khi hủy, hạ theo lịch khi hết cửa sổ.
9. Thứ tự áp dụng voucher với chiết khấu hạng, và mỗi đơn tối đa 1 voucher.
10. Order giữ bản sao hạng thành viên thay vì gọi đồng bộ sang Loyalty.
11. Order gọi REST đồng bộ sang Catalog để lấy giá, thay vì giữ bản sao SKU.
12. Ngữ nghĩa hủy đơn theo từng trạng thái, và trạng thái REQUIRES\_ATTENTION.
13. Không dùng Config Server và Eureka, dùng ConfigMap, Secret và DNS của Kubernetes.
14. MongoDB cho notification-service.

Mỗi ADR gồm: bối cảnh, các lựa chọn, quyết định, đánh đổi.

## 17. Câu hỏi tự kiểm tra sau khi làm xong

- Nếu Order Service chết ngay sau khi nhận `PaymentSucceeded` nhưng trước khi cập nhật DB, điều gì xảy ra khi nó khởi động lại?
- Nếu `ReleaseInventory` được gửi hai lần, kho có bị cộng dư không?
- Nếu cổng thanh toán đã trừ tiền khách nhưng webhook bị mất, hệ thống phát hiện và sửa như thế nào?
- Nếu khách thanh toán thành công đúng lúc đơn vừa hết hạn, tiền và hàng được xử lý ra sao?
- Vì sao TTL ở Inventory phải dài hơn timer của Order? Chuyện gì xảy ra nếu đặt ngược lại?
- Vì sao chạy nhiều outbox poller cùng lúc có thể làm sai thứ tự message của một đơn?
- Vì sao không dùng 2PC (distributed transaction) cho bài toán này?
- Vì sao cộng điểm thưởng không nên nằm trong Saga?
