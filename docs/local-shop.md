# Web demo bán hàng chạy trên máy cá nhân

Web khách hàng: **http://localhost:8000/shop**. Dashboard Streamlit cũ dành cho
admin: **http://localhost:8501**. Cả hai dùng chung SQLite trong Docker volume
`recsys_web-data` để lưu tài khoản, giỏ hàng, đơn hàng giả lập và lịch sử tương tác.

## Khởi động

Chạy trong thư mục gốc của repository bằng PowerShell:

```powershell
. .\scripts\load-env.ps1
dc up -d --build redis kafka kafka-init streaming api ui
dc ps
```

Nếu Redis chưa có dữ liệu gợi ý, chạy lại các bước nạp dữ liệu, batch và replay
theo hướng dẫn demo hiện có của repository. Web vẫn mở được khi chưa có dữ liệu,
nhưng danh sách sản phẩm và gợi ý sẽ trống.

## Tài khoản

Sáu tài khoản demo đều có mật khẩu `1`:

| Username | User ID trong dữ liệu lịch sử |
| --- | ---: |
| `demo_512698113` | 512698113 |
| `demo_529147636` | 529147636 |
| `demo_518806322` | 518806322 |
| `demo_555502167` | 555502167 |
| `demo_551316488` | 551316488 |
| `demo_529365373` | 529365373 |

Admin: `admin` / `1`. Đăng nhập ở trang cửa hàng sẽ chuyển đến dashboard;
vào thẳng cổng 8501 cũng có biểu mẫu đăng nhập admin. Tài khoản mới được tạo
bằng nút **Tạo tài khoản mới**, với username dài 3–32 ký tự và mật khẩu tối thiểu
6 ký tự. Các username demo chỉ là bí danh cho ID số có sẵn, không phải tên
người dùng hoặc mật khẩu lấy từ bộ dữ liệu REES46.

## Kịch bản trình diễn

1. Chọn **Điền tài khoản demo**, rồi **Đăng nhập**. Xem mục **Dành cho bạn** và **Đang được quan tâm**.
2. Mở **Xem chi tiết** để ghi `view`, **Thêm vào giỏ** để ghi `cart`, rồi chọn **Mua mô phỏng** trong chi tiết để ghi `purchase`.
3. Xem mục **Hoạt động gần đây**. Sau vài giây nhấn **Làm mới gợi ý** để quan sát gợi ý
   được cập nhật qua Kafka → Spark Streaming → Redis.
4. Đăng xuất, tạo một tài khoản mới. Tài khoản mới bắt đầu bằng gợi ý thịnh
   hành và dần có gợi ý theo tương tác. Giỏ hàng và mua hàng chỉ là mô phỏng,
   không có thanh toán thật.
5. Đăng nhập `admin` / `1` để xem dashboard kỹ thuật như trước, gồm gợi ý,
   xu hướng, độ tương tự và đánh giá.

Backend tự xác định `user_id` số từ phiên đăng nhập; trình duyệt không được tự
chọn ID khi phát sự kiện. Sự kiện được lưu vào SQLite rồi gửi sang Kafka theo
schema `Event` hiện có. Nếu Kafka tạm thời không sẵn sàng, sự kiện vẫn được lưu
và sẽ được thử gửi lại khi có tương tác tiếp theo.

Do replayer dùng thời gian lịch sử năm 2019, sự kiện tạo từ web được đóng dấu
ngay sau đồng hồ sự kiện Spark hiện tại để phục vụ demo. Tài khoản mới được cấp
ID từ dải 2.000.000.000 để phù hợp giới hạn số nguyên 32 bit của Spark ALS.
Batch ALS hiện không tự huấn luyện lại từ các sự kiện web mới; phần real-time
xử lý chúng ngay qua Kafka và Spark.

Các endpoint gợi ý nghiên cứu cũ vẫn mở để tương thích. Mật khẩu `1` chỉ dùng
cho demo local; không mở stack này ra Internet. Để giữ tài khoản, dùng `dc down`
**không có `-v`**. `dc down -v` sẽ xóa volume SQLite cùng các volume Redis và
checkpoint.
