# DataPilot AI — Nền tảng Web AI Agent Phân tích Dữ liệu Doanh nghiệp (DA301)

Hệ thống tích hợp hợp nhất **DataPilot AI (v2.2 / v4.0 / v5.0)** cùng hai bộ chuyên đề thực chiến học phần **DA301 — Kỹ năng Phân tích Dữ liệu cùng AI Agent**:
- **Đề 08 — Chuỗi rạp Galaxy Cinema (`GLX-OPS-DA-08`):** Kho dữ liệu phân tích `SQLite3` (`de08_ket_qua/galaxy_cinema_agg.db`), 45 Skills trên 7 Agent chuyên trách (`skills_catalog/registry_30_skills.json`), chẩn đoán sâu `Q1–Q8`, dự báo lấp đầy 7 ngày (`HistGB`), phân tích 32.617 đánh giá khách hàng và bộ kiểm thử 30/30 câu hỏi nghiệp vụ + bẫy từ chối PII/hợp đồng.
- **Đề 09 — Công ty Phân phối Thiết bị Thành Công (B2B Analytics — Nhóm 7 QTKD2):** 12 tệp dữ liệu gốc chỉ đọc (`du_lieu_goc/`, `48.480` dòng thô), 04 Core Skills (`skills/skill_1..4.py`), tính toán tất định `Decimal (ROUND_HALF_UP)` đối soát độc lập `SQLite3 (6/6 diff = 0)`, 03 chốt kiểm soát con người (**HITL Gates 1–3**, cách ly `5,94% > 5,0%`) và kiểm thử sống `T01–T08`.

---

## 1. Cấu trúc Kho mã nguồn (Chuẩn GitHub & Zero-Config Vercel)

```text
.
├── index.html                      # Giao diện Web DataPilot AI đa tầng (Chart.js + ECharts)
├── server_agent_nhom7.py           # Máy chủ HTTP Python & Serverless Handler hợp nhất
├── app.py                          # Điểm vào WSGI cho Vercel (app) / chạy local\n├── pyproject.toml                  # Khai báo entrypoint Vercel: app = "app:app"\n├── vercel.json                     # Cấu hình định tuyến Zero-Config trên Vercel
├── requirements.txt                # Thư viện Python tối giản cho môi trường Cloud
├── agent_config.json               # Cấu hình kiến trúc 5 tầng, HITL & rào chắn Đề 09
├── AGENTS.md                       # Quy tắc vận hành cho Google Antigravity Agent
├── .agents/
│   ├── skills.json                 # Đăng ký 10 bộ Antigravity Skills chuyên sâu
│   └── skills/*/SKILL.md           # 10 Antigravity Skills bao phủ toàn bộ 45+12+4 kỹ năng
├── skills/                         # 04 Core CLI Skills độc lập (Đề 09)
├── skills_catalog/
│   └── registry_30_skills.json     # Danh mục 45 Skills & 7 Agents DataPilot AI
├── du_lieu_goc/                    # [CHỈ ĐỌC] 12 tệp dữ liệu gốc Đề 09 (48.480 dòng)
├── de08_ket_qua/                   # [CHỈ ĐỌC] Kho SQLite, JSON, biểu đồ, báo cáo & slide Đề 08
├── assets/                         # Tài nguyên hình ảnh tối ưu cho giao diện Web
└── docs/                           # Tài liệu đặc tả kỹ thuật SRS v4.0 & TechSpec v5.0
```

---

## 2. Chạy Trực tiếp trên Máy Cá nhân (Localhost)

Yêu cầu **Python 3.9+** (toàn bộ động cơ tính toán cốt lõi dùng thư viện chuẩn Python + `SQLite3`; tùy chọn cài `requirements.txt` khi xuất `.docx`/`.xlsx`):

```bash
# Cài đặt thư viện xuất báo cáo (tùy chọn)
pip install -r requirements.txt

# 1. Khởi chạy máy chủ Web AI Agent tại http://127.0.0.1:8090
python server_agent_nhom7.py --host 127.0.0.1 --port 8090

# 2. Chạy bộ kiểm thử tự động toàn diện (API + HITL Gate 2 + SQLite diff=0 + T07/T08)
python server_agent_nhom7.py --test
```

---

## 3. Đẩy lên GitHub & Triển khai Vercel (Zero-Config)

1. Khởi tạo Git và đẩy thẳng thư mục gốc này lên kho GitHub:
   ```bash
   git init
   git add .
   git commit -m "feat: initial clean DataPilot AI web agent & Antigravity skills"
   git branch -M main
   git remote add origin https://github.com/<username>/<repo>.git
   git push -u origin main
   ```
2. Đăng nhập [vercel.com](https://vercel.com) → **Add New... → Project** → **Import** kho GitHub vừa đẩy.
3. Giữ nguyên cấu hình mặc định (**Framework Preset: Other**) và nhấn **Deploy** — Vercel tự nhận `pyproject.toml` (`app = "app:app"`), lưu cơ sở dữ liệu phiên tạm thời an toàn trên `/tmp` và phục vụ giao diện trực tuyến 24/7 không cần tài khoản đăng nhập.

