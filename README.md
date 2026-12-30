# Chương 08 · Giao thức nhất quán và hệ thống quorum

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 08 · Kho khóa – giá trị với Gossip và Tombstone

Khởi động năm tiến trình replica S1–S5 giao tiếp qua socket. Proxy kiểm tra quorum Gifford với NR và NW tùy chỉnh và chọn bản mới nhất khi đọc. Mỗi nút chọn ngẫu nhiên một nút khác để trao đổi Push-Pull mỗi 2 giây. Đánh dấu khóa đã xóa bằng tombstone và ghi log hội tụ.

[Mã nguồn](Lab08/code/) · [Nhật ký chạy](Lab08/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.pdf) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.pdf)

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect08-htpt` và chạy `.\Lab08\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab08/run.bat) trong File Explorer.
3. Khi kịch bản kết thúc, nhấn phím bất kỳ để đóng cửa sổ.

### Giải thích lệnh chạy

`run.bat` chuyển các tham số cho `code\main.py`. Với 5 replica, `--nr` là số phản hồi cần để đọc, còn `--nw` là số phản hồi để xác định phiên bản trước khi ghi và số ACK cần để xác nhận ghi hoặc xóa. Mặc định cả hai đều bằng 3.

### Chạy trực tiếp bằng Python

```powershell
python -X utf8 -u .\Lab08\code\main.py
```

Cờ `-X utf8` bật chế độ UTF-8 và `-u` hiển thị log ngay khi chương trình ghi ra.

## Tình huống demo

**Chạy mặc định.** Xem các dòng `[STATUS]` để theo dõi phiên bản của từng nút.

1. **Ghi và đọc.** S1–S3 xác nhận ghi `user1 = Bob` v1. Client đọc từ S3, S4, S5 và chọn v1 dù S4, S5 còn trống.
2. **Đồng bộ.** Mỗi nút chọn ngẫu nhiên một nút khác để trao đổi Push-Pull sau mỗi 2 giây. Dòng `[GOSSIP]` cho biết cặp nút trao đổi. Thứ tự và số lượt đồng bộ có thể thay đổi.
3. **Xóa.** Client ghi tombstone v2 rồi đợi cả 5 nút hội tụ. Lần đọc cuối phải có `is_tombstone = True` và `value = None`.

**Thử riêng từng cấu hình** bằng các lệnh sau tại thư mục chương.

```powershell
.\Lab08\run.bat --nr 4 --nw 3
.\Lab08\run.bat --nr 2 --nw 3
.\Lab08\run.bat --nr 4 --nw 2
```

| NR / NW | Kết quả cần kiểm tra |
| --- | --- |
| 4 / 3 | Đọc cần 4 phản hồi, ghi cần 3 ACK. Cả 5 nút hội tụ về tombstone v2. |
| 2 / 3 | Bị từ chối vì `NR + NW = 5`, vi phạm điều kiện `NR + NW > 5`. |
| 4 / 2 | Bị từ chối vì `2 × NW = 4`, vi phạm điều kiện `2 × NW > 5`. |

## Kết quả chạy

Lần chạy mặc định kết thúc với `All 5 replicas converged to TOMBSTONE!` và `Deleted key remains absent`. Hai cấu hình sai dừng trước khi tạo replica với thông báo `Invalid Gifford quorum configuration`.

## Ảnh chụp màn hình

![Gossip và hội tụ tombstone v2](screenshots/demo.png)
