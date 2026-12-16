# Báo cáo nhóm (sao chép sang submission/REPORT.md)

1. **Tổng quan**: sơ đồ kiến trúc nhóm, khác biệt so với đặc tả và lý do. _(điền)_
2. **Môi trường chạy thật**: máy, RAM/CPU cấp cho Docker, hệ điều hành, kiến trúc CPU, runtime sandbox (gVisor hay runc cứng hóa). _(điền)_
3. **Bảng service**: container, trạng thái, RAM đo bằng `docker stats` tại thời điểm chụp. _(điền)_
4. **Kết quả kiểm thử**: 3 lần `make test` (số case đạt, thời gian, ID lần chạy). _(điền)_
5. **Bằng chứng dữ liệu**: replay, delete, contract fail -> Gold giữ nguyên -> publish lại, lineage. _(điền)_
6. **An toàn**: ma trận quyền đã kiểm, prompt injection, sandbox (thử gì, kết quả), rủi ro còn lại. _(điền)_
7. **Quan sát**: SLO, alert đã thử kích hoạt, panel, trace. _(điền)_
8. **Chi phí LLM** cho toàn bộ quá trình. _(điền)_
9. **Lỗi thật đã gặp và cách sửa** (ít nhất 5, nêu nguyên nhân gốc). _(điền)_
10. **Hạn chế chưa làm / chưa kiểm chứng.** _(điền)_
11. **Đóng góp từng thành viên** (khớp lịch sử git). _(điền)_
