# Viết kịch bản

Mỗi file YAML trong `scenarios/` là một kịch bản. Sửa file rồi bấm chạy lại trên dashboard, không cần khởi động lại.

```yaml
id: tao-don                       # duy nhất
name: Tạo đơn hàng
tags: [smoke, e2e]
severity: critical                # critical | high | normal | low
vars:
  sku: "SKU-{{ .uid }}"           # uid khác nhau ở mỗi lần chạy
setup:    [...]                   # hỏng thì bỏ qua steps
steps:    [...]
teardown: [...]                   # luôn chạy, kể cả khi hỏng hoặc bị dừng
```

Trường khác: `cases` (mỗi case chạy và báo cáo riêng), `locks: [ten]` (không chạy chồng với kịch bản cùng khoá), `retries`, `timeout`, `owner`, `description`, `quarantine: "lý do"` (vẫn chạy, không tính vào kết luận).

## Các bước

Mỗi bước có đúng một hành động.

```yaml
# API. Không ghi expect.status thì status phải < 400.
- http: { service: order, method: POST, path: /v1/orders, headers: {...}, query: {...}, json: {...} }   # hoặc form, body
  expect: { status: 201, body.status: PENDING }
  capture: { orderId: body.id }

# PostgreSQL. query chạy trong transaction READ ONLY; exec cần allow_write.
- postgres: { conn: orders, query: "select status from orders where id = $1", args: ["{{ .orderId }}"] }
  expect: { count: 1, rows.0.status: PAID }
  eventually: { timeout: 10s }

# Redis. key đọc kiểu, giá trị và TTL cùng lúc; cmd chạy lệnh bất kỳ.
- redis: { conn: cache, key: "order:{{ .orderId }}" }
  expect: { type: string, json.status: PAID, ttl_ms: { gt: 0 } }
- redis: { conn: cache, cmd: [ZSCORE, bang-xep-hang, an] }

# Kafka. Nghe từ đúng lúc kịch bản bắt đầu, nên không lỡ message gửi trước bước này.
- kafka:
    conn: main
    topic: shop.orders
    consume: { match: { value.order_id: "{{ .orderId }}" }, exact: 1, within: 10s }
  expect: { message.value: { schema: order-created.schema.json } }
- kafka: { conn: main, topic: shop.orders, produce: { key: k, headers: {...}, value: {...} } }

- parallel: [ ... ]                                   # các bước con chạy cùng lúc
- use: login                                          # gọi flow; chỉ lấy lại những gì ghi trong capture
  with: { email: a@b.vn }
  capture: { token: token }
- call: reconcile                                     # hàm Go trong internal/custom
  with: {...}
- set: { x: "{{ add .n 1 }}" }
- sleep: 500ms                                        # nên tránh, dùng eventually
```

Kafka `consume`: `min: n` dừng ngay khi đủ (mặc định 1). `exact: n` chờ thêm `settle` để bắt message trùng. `exact: 0` khẳng định không có message nào trong suốt `within`.

Dùng kèm bất kỳ bước đơn nào:

| Trường | Ý nghĩa |
|---|---|
| `eventually: {timeout, interval}` | Thử lại đến khi đạt. Cho xử lý bất đồng bộ |
| `consistently: {timeout, interval}` | Phải đúng suốt khoảng thời gian |
| `repeat: {times, concurrency}` | Bắn nhiều lần. Kết quả: `statuses.201`, `results.*.body.id`, `errors`. Có biến `.index` |
| `if: "{{ .x }}"` | Bỏ qua khi rỗng, false hoặc 0 |
| `continue_on_failure: true` | Hỏng vẫn đi tiếp; kịch bản vẫn bị tính là hỏng |

## Dữ liệu trả về để kiểm tra

| Bước | Trường |
|---|---|
| http | `status`, `headers.ten-chu-thuong`, `body`, `duration_ms`, `size` |
| postgres | `rows`, `count`, `affected` |
| redis key | `exists`, `type`, `value`, `json`, `ttl_ms` (null là không hết hạn), với cluster thêm `slot`, `node` |
| redis cmd | `value`, `json`, `exists` |
| kafka | `count`, `message` (đầu tiên), `messages`, mỗi message có `key`, `headers`, `value`, `partition`, `offset` |

Đường dẫn: `body.items.0.sku`, `body.items.-1`, `body.items.*.sku`, `body.items.#` (độ dài), `a\.b` khi tên có dấu chấm.

## Phép so

`duong.dan: gia_tri` là so bằng. Phép khác: `duong.dan: { phep: gia_tri }`. Muốn so cả object, dùng `{ eq: {...} }`.

`eq` `ne` `gt` `gte` `lt` `lte` `between: [a, b]` `approx: [x, sai_so]` `contains` `not_contains` `matches` `in` `not_in` `exists` `empty` `len` `type` `like` (khớp một phần object) `unordered` `unique` `sorted: asc` `every: {lt: 300}` `schema: file.json`

`type` nhận: string, number, integer, bool, object, array, null, uuid, datetime, email. Số so theo giá trị chính xác, không mất độ chính xác với số lớn.

## Biến và hàm

Biến có sẵn: `.uid` `.runId` `.scenarioId` `.caseName` `.env`, cùng mọi thứ trong `vars` của config.

Hàm: `uuid` `randString 8` `randInt 1 10` `now` `nowUnix` `nowAdd "1h"` `add` `sub` `mul` `upper` `lower` `repeat "a" 300` `sha256` `hmac256 "khoá" .x` `base64` `json` `env "TEN"` `get "a.b.0"`.

- Chuỗi chỉ gồm một `{{ }}` giữ nguyên kiểu: `qty: "{{ .qty }}"` gửi đi số, không phải chuỗi.
- Biến trong cùng khối `vars` không tham chiếu nhau được; dùng bước `set` cho việc đó.
- Hash tag của Redis Cluster viết là `"stock:{ {{- .sku -}} }"`, cho ra `stock:{ABC}`.
- Không nhúng `{{ }}` vào SQL. Dùng `$1` và `args`.

## Bước viết bằng Go

Thêm hàm vào `internal/custom/custom.go` rồi gọi bằng `call`. Hàm nhận mọi kết nối và trả về một map, sau đó `expect` và `capture` dùng như thường. `reconcile` trong file đó là ví dụ đối soát hai database.
