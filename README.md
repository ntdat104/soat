# Soát

Framework Go để kiểm thử đầu cuối hệ thống nhiều service: gọi API, kiểm tra PostgreSQL, Redis (standalone và cluster) và Kafka trong cùng một kịch bản, kèm dashboard theo dõi trực tiếp.

## Chạy thử trong vài phút

**Bằng Docker** (Kafka thật, không cần cài gì thêm):

```sh
make docker-up      # in ra địa chỉ và mã truy cập dashboard
make docker-run     # chạy toàn bộ kịch bản
```

**Không Docker** (cần Go 1.26+, PostgreSQL và Redis cài sẵn; Kafka được nhúng trong bản demo):

```sh
make infra-up       # PostgreSQL, Redis, Redis Cluster 3 node
make demo           # cửa sổ 1: hệ thống mẫu
make serve          # cửa sổ 2: http://127.0.0.1:7788
make run            # cửa sổ 3, hoặc bấm "Chạy tất cả" trên dashboard
```

**Xem nó bắt lỗi.** Bản demo có sẵn 5 lỗi để cài cắm. Tắt `make demo` rồi chạy:

```sh
SHOP_BUG=oversell ./bin/shopdemo
```

| `SHOP_BUG` | Lỗi | Kịch bản bắt được |
|---|---|---|
| `oversell` | Bán quá số hàng còn | `inventory-oversell` |
| `duplicate-event` | Gửi trùng message Kafka | `order-happy-path`, `order-idempotency` |
| `no-ttl` | Phiên đăng nhập không hết hạn | `session-redis` |
| `lost-refund` | Huỷ đơn mà không trả hàng về kho | `payment-declined` |
| `slow-price` | API chậm 900ms | `product-latency` |

## Dùng cho hệ thống của bạn

1. Sao chép `config/staging.example.yaml`, điền địa chỉ. Mật khẩu để trong biến môi trường.
2. `./bin/soat doctor --config config/staging.yaml` để kiểm tra kết nối.
3. Xoá kịch bản mẫu trong `scenarios/` và `flows/`, viết kịch bản của bạn. Cú pháp ở [docs/SCENARIOS.md](docs/SCENARIOS.md).
4. `./bin/soat validate`, rồi `./bin/soat run --tags smoke`.

Mọi kết nối mặc định **chỉ đọc**. Chỉ bật `allow_write` ở môi trường test. Lưu ý: việc này không chặn API của bạn ghi dữ liệu, nên đừng trỏ kịch bản có `POST` vào production.

## Lệnh

| Lệnh | Việc |
|---|---|
| `soat serve` | Mở dashboard |
| `soat run [--tags a,b] [--exclude c] [--id x] [--fail-fast] [--workers 8]` | Chạy kịch bản, ghi `reports/junit.xml` và `reports/report.html` |
| `soat validate` | Bắt lỗi cú pháp, tên service sai, toán tử sai mà không gọi hệ thống |
| `soat doctor` | Kiểm tra kết nối tới mọi thành phần |
| `soat list` | Liệt kê kịch bản |

Mã thoát của `run`: `0` đạt, `1` hệ thống trả kết quả sai, `2` lỗi cấu hình hoặc hạ tầng.

Dashboard mở ra ngoài máy (`--addr 0.0.0.0:7788`) thì bắt buộc đặt `SOAT_TOKEN`. Khi đó hãy đặt sau một proxy có HTTPS.

## Thư mục

```
cmd/soat          CLI                     scenarios/   kịch bản YAML
cmd/shopdemo      hệ thống mẫu            flows/       bước dùng lại (đăng nhập, dọn dẹp...)
internal/engine   bộ chạy                 schemas/     JSON Schema cho response và message
internal/driver   HTTP, PG, Redis, Kafka  config/      môi trường
internal/custom   bước viết bằng Go       web/         dashboard, một file HTML
```

Lý do thiết kế: [docs/DESIGN.md](docs/DESIGN.md). Báo cáo mẫu có một lỗi thật để xem thử: mở `docs/bao-cao-mau.html` bằng trình duyệt.
