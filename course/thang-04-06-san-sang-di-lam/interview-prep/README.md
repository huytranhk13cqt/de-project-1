# Interview Prep Kit — Junior Data Engineer

> Bộ luyện **đúng các vòng phỏng vấn DE** (khác SWE). Phần giải thích tiếng Việt; **mọi câu trả lời/đề luyện ở dạng tiếng Anh** vì bạn phỏng vấn bằng tiếng Anh (WA).

## Vòng phỏng vấn DE điển hình (và file tương ứng)
| Vòng | Bạn cần gì | File |
|---|---|---|
| Recruiter screen | Pitch ngắn + vì sao DE | `behavioral-star.md` (story 6) |
| **SQL** (gần như luôn có) | window, top-N theo nhóm, period-over-period | **`sql-drills.md`** ✅ chạy được |
| Python-on-data | pandas/PySpark cơ bản, xử lý file/dữ liệu bẩn | (dùng lại lab Tháng 1–2 của khóa) |
| **Data modeling** (vòng riêng của DE) | star schema, grain, **SCD2** | `data-modeling-scd.md` |
| **System design** (luồng dữ liệu) | batch-default, idempotency, DQ, chi phí | `system-design.md` |
| Behavioral | STAR, ownership, học nhanh | `behavioral-star.md` |

> Khác SWE: **SQL sâu hơn nhiều**, có hẳn **vòng data modeling**, "system design" = *luồng dữ liệu* (không phải kiến trúc app/QPS), **ít DSA hàn lâm** — đặc biệt đúng với **SME** (thiên thực hành, không đố thuật toán).

## Thứ tự ưu tiên luyện (ROI cao → thấp)
1. **SQL** (`sql-drills.md`) — luyện *hằng ngày*. Bar junior = làm trơn **top-N theo nhóm** + **period-over-period**.
2. **Data modeling / SCD** (`data-modeling-scd.md`) — vòng riêng, nhiều người trượt vì không nói được SCD2.
3. **System design** (`system-design.md`) — học khung 9 bước, luôn kèm *tradeoff + chi phí*.
4. **Behavioral** (`behavioral-star.md`) — chuẩn bị 6 STAR story từ capstone.

## Lịch ôn gợi ý (lồng vào Tháng 6 của lộ trình)
- **Hằng ngày:** 3–5 bài SQL (`sql-drills.md` → rồi DataLemur/StrataScratch cho volume). Nói to cách nghĩ.
- **2–3 buổi/tuần:** 1 đề system design (bấm giờ 12') + 1 chủ đề modeling.
- **Hằng tuần:** 1 buổi **mock interview** (nhờ bạn bè / thu âm tự nghe lại): 2 câu SQL + 1 system design + 2 behavioral.
- **Trước mỗi phỏng vấn thật:** đọc lại `behavioral-star.md` + chuẩn bị 2–3 câu hỏi ngược.

## Lợi thế lớn nhất của bạn
Bạn có **capstone end-to-end thật** → mọi vòng đều có thể **kể từ kinh nghiệm**: SQL/modeling từ warehouse của bạn, system design = chính kiến trúc capstone, behavioral = hành trình build nó. Phần lớn ứng viên junior chỉ "đọc về" những thứ này. **Hãy luôn neo câu trả lời vào dự án thật của bạn.**

## Lăng kính WA-SME
- SME phỏng vấn **thực dụng**: "bạn tự dựng & vận hành pipeline được không?", "giữ chi phí thấp thế nào?", "xử lý dữ liệu bẩn ra sao?".
- **Đề cao:** ownership, pragmatism, học nhanh, giao tiếp. **Giảm nhẹ:** LeetCode khó, kiến trúc tỉ-record.
- Đừng over-engineer câu trả lời — *"simple, cheap, and I can run it myself"* là điểm cộng.

## Liên hệ phase sau (chưa build)
Job-search kit (CV tiếng Anh cho WA SME, LinkedIn/portfolio, networking/referral, application tracker) + kế hoạch chứng chỉ Databricks DE Associate — sẽ bổ sung khi bạn cần (xem `../README.md`).
