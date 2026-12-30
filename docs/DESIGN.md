# Lý do thiết kế

| Quyết định | Vì sao |
|---|---|
| Kịch bản là YAML, lối thoát là Go | QA đọc và sửa được, review như code. Logic khó thì viết hàm Go, vẫn chung cách kiểm tra và bằng chứng |
| Mọi driver trả về một dạng dữ liệu | Một bộ phép so dùng cho HTTP, SQL, Redis, Kafka |
| Chụp offset Kafka trước khi kịch bản hành động | Consumer mở sau thì lỡ message, mở bằng group thì phải chờ rebalance. Đọc thẳng từ offset đã chụp tránh cả hai |
| `exact` chờ thêm một khoảng | Gửi trùng là lỗi hay gặp nhất của hệ thống message, và chỉ lộ ra sau khi message đầu đã tới |
| `eventually` thay cho `sleep` | Nhanh khi hệ thống nhanh, không chập chờn khi hệ thống chậm |
| Mỗi kịch bản tự tạo dữ liệu bằng `uid` | Chạy song song được, thứ tự không ảnh hưởng kết quả |
| Tách "sai" và "lỗi" | Sai là hệ thống trả kết quả không đúng. Lỗi là không kiểm tra được, ví dụ mất kết nối DB. Hai việc do hai nhóm khác nhau xử lý |
| Response 5xx không bao giờ âm thầm đạt | Bước http không ghi `status` tự động đòi < 400 |
| Chạy lại rồi mới đạt được đánh dấu chập chờn | Retry không được phép giấu lỗi |
| Cách ly phải có lý do | Kịch bản hỏng không chặn phát hành nhưng vẫn hiện ra, không bị quên |
| Kiểm tra cú pháp trước khi chạy | Gõ sai tên service hay phép so báo ngay, không phải sau 5 phút |
| Mặc định chỉ đọc; lệnh Redis toàn server bị chặn | PostgreSQL tự từ chối ghi nhờ READ ONLY. `FLUSHALL`, `KEYS` không bao giờ được gửi |
| Che bí mật bằng cả tên trường lẫn giá trị | Token đăng nhập xuất hiện lại trong khoá Redis hay thông báo lỗi cũng bị che |
| Kết quả là file JSON | Không cần thêm database. Kết quả từ CLI hay CI chép vào là hiện trên dashboard |
| Dashboard là một file HTML nhúng trong binary | Không cần Node, không gọi CDN. Báo cáo tĩnh cho CI dùng chính file này |

Mỗi lần chạy kịch bản có một trace ID, gửi qua header `traceparent`, nên tìm được trên Jaeger hay Tempo nếu hệ thống của bạn có tracing.

## Giới hạn

- Chưa có gRPC, GraphQL subscription, WebSocket. Có thể thêm bằng `call`.
- Message Avro hoặc Protobuf hiện ở dạng `value_base64`; muốn kiểm tra nội dung thì giải mã trong hàm Go.
- `repeat` để tìm lỗi tranh chấp, không thay công cụ load test như k6.
- Dashboard chạy mỗi lúc một lượt. Khoá (`locks`) chỉ có hiệu lực trong một lượt chạy.
