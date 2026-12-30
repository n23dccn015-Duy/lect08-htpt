# Chương 08 · Giao thức nhất quán và hệ thống quorum

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 08 · Kho khóa – giá trị với Gossip và Tombstone

Khởi động năm tiến trình replica S1–S5 giao tiếp qua socket. Proxy kiểm tra quorum Gifford với NR và NW tùy chỉnh và chọn bản mới nhất khi đọc. Mỗi nút chọn ngẫu nhiên một nút khác để trao đổi Push-Pull mỗi 2 giây. Đánh dấu khóa đã xóa bằng tombstone và ghi log hội tụ.

[Mã nguồn](Lab08/code/) · [Nhật ký chạy](Lab08/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.docx) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.docx)

<details>
<summary>Đề bài gốc và tiêu chí chấm · Nhóm 2, dòng 7 trong bảng giao bài</summary>

**Distributed Gossip & Quorum KV Store Simulator**<br>
Python, Java, or Go (TCP/UDP Sockets)

5 replica servers (S1..S5) combining Gifford Quorums (NR, NW), 2s Push-Pull Anti-Entropy gossip, and Tombstones.

Replica & proxy code, anti-entropy convergence & tombstone trace logs, design report.

- Gifford Quorum Voting Implementation (35%): Configurable NR/NW thresholds and highest-version read resolution.
- Anti-Entropy Sync Logic (30%): Periodic 2-second Push-Pull gossip synchronization between random peers.
- Tombstone Handling (25%): Death Certificates (is_tombstone) for reliable distributed key deletions.
- Documentation (10%): Clear code comments and architectural summary of convergence behavior.

</details>

Nội dung thực hành theo tài liệu Lecture 08, trang 41–43 của tệp PDF.

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect08-htpt` và chạy `.\Lab08\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab08/run.bat) trong File Explorer.
3. Đọc kết quả trong cửa sổ lệnh. Khi kịch bản hoàn tất, nhấn phím bất kỳ để đóng cửa sổ.

Để chạy trực tiếp từ `lect08-htpt`, dùng lệnh sau.

```powershell
python -X utf8 -u .\Lab08\code\main.py
```

## Kết quả chạy

Mặc định NR = NW = 3. S1, S2, S3 xác nhận ghi `user1 = Bob` v1. Đọc từ S3, S4, S5 vẫn trả v1 khi S4 và S5 còn trống. Xóa tạo bản ghi `is_tombstone = true` v2. Sau các lượt Push-Pull, cả 5 nút đều giữ tombstone v2 và lần đọc cuối xác nhận khóa đã xóa.

Client ghi tuần tự, lấy phiên bản trên NW nút và chờ NW xác nhận. Lệnh đầu dưới đây cũng hội tụ đủ 5 tombstone. Lệnh thứ hai bị từ chối vì NR + NW = 5.

```powershell
.\Lab08\run.bat --nr 4 --nw 3
.\Lab08\run.bat --nr 2 --nw 3
```

## Ảnh chụp màn hình

![Gossip và hội tụ tombstone v2](screenshots/demo.png)
