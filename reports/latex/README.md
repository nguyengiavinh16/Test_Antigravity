# Báo cáo Khoa học LaTeX cho Dự án CryptoGuard

Thư mục này chứa mã nguồn LaTeX chuẩn khoa học (tiếng Việt) của dự án **CryptoGuard**, tập trung sâu vào **Giới thiệu (Introduction)**, **Xử lý Dữ liệu (Data Processing)** và **Phương pháp luận (Methodology)**.

## Cấu trúc thư mục

- `main.tex`: Tệp chính điều phối toàn bộ báo cáo, hỗ trợ cả **pdfLaTeX** (`utf8` + `T5` + `babel`) và **XeLaTeX / LuaLaTeX** (`fontspec` + `babel`).
- `sections/01_introduction.tex`: Giới thiệu, phát biểu bài toán, khoảng trống nghiên cứu và đóng góp chính.
- `sections/02_system_architecture.tex`: Kiến trúc tổng thể Lambda/Lakehouse + Real-time Feedback Loop kèm sơ đồ TikZ.
- `sections/03_data_processing.tex`: Chi tiết 10 nguồn dữ liệu, 13 Kafka topics, chuẩn hóa 4 sàn + Ethereum ERC-20, khử trùng lặp, gap/DLQ, và chuỗi ETL Medallion (Bronze $\to$ Silver $\to$ Gold) trên Spark/Iceberg & Airflow.
- `sections/04_methodology.tex`: Cửa sổ thời gian sự kiện, đặc trưng vi cấu trúc, baseline thích nghi Redis/Welford-EWMA, hệ luật đa hành vi, thuật toán lan truyền vết bẩn đồ thị (Taint + PageRank), cầu nối on-chain $\to$ off-chain, mô hình lai Isolation Forest/XGBoost và AI giải thích được (SHAP / gain $\times$ z-deviation).
- `sections/05_experiments_results.tex`: Thiết lập thực nghiệm, kiểm thử phần mềm (`19/19`), kết quả đánh giá Output O6, kiểm chứng Elliptic AML Output O3, các đầu ra O1--O8 và hạn chế nghiên cứu.
- `sections/06_conclusion.tex`: Kết luận và hướng phát triển tiếp theo.
- `references.bib`: Danh mục tài liệu tham khảo BibTeX.

## Hướng dẫn biên dịch

### Cách 1: Dùng Overleaf (Khuyên dùng)
1. Nén toàn bộ thư mục `reports/latex/` thành file `.zip` và tải lên Overleaf (`New Project -> Upload Project`).
2. Trong `Menu -> Compiler`, chọn **`pdfLaTeX`** (mặc định, tương thích sẵn gói `T5` tiếng Việt) hoặc **`XeLaTeX`** (nếu có sẵn font `DejaVu Serif`).
3. Chọn tệp chính là `main.tex` và nhấn **Recompile**.

### Cách 2: Biên dịch cục bộ bằng TeX Live / MiKTeX

Với `pdfLaTeX` (cần cài gói `vntex` / `babel-vietnamese`):
```bash
cd reports/latex
pdflatex main.tex
bibtex main
pdflatex main.tex
pdflatex main.tex
```

Hoặc với `latexmk`:
```bash
cd reports/latex
latexmk -pdf main.tex
```

Hoặc với `XeLaTeX`:
```bash
cd reports/latex
xelatex main.tex
bibtex main
xelatex main.tex
xelatex main.tex
```
