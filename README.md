# Phân tích khí hậu toàn cầu GHCN-Daily với Apache Spark

Mini-project môn Dữ liệu lớn (CO5135), Trường Đại học Bách Khoa – ĐHQG-HCM.

**Nhóm:** Huỳnh Đức Đạt (2470296), Đồng Đức Mạnh (2470088), Lư Hoàng Duy (2470079)
**Giảng viên:** PGS. TS. Thoại Nam, TS. Lê Thanh Vân

Pipeline PySpark 4.0 chạy trên Kubernetes xử lý toàn bộ NOAA GHCN-Daily (3,26 tỷ dòng thô): ETL sang Parquet, chuẩn khí hậu 1991–2020, dị thường và xu hướng ấm lên, sóng nhiệt, dự báo TMAX ngày mai, phân cụm khí hậu bằng KMeans, và đo khả năng mở rộng với 2/4/8/12 core.

## Kết quả chính

- Lần chạy đầy đủ: 3.258.458.131 dòng thô, 2.028.420.898 dòng sạch, 3.007 giây trên 12 core.
- Truy vấn Parquet nhanh hơn CSV.gz 17,2 lần (9,6 giây so với 165,4 giây).
- Trung vị xu hướng nhiệt độ +0,28 (TMAX) và +0,30 (TMIN) °C mỗi thập kỷ; 88% và 92% trạm ấm lên.
- Dự báo TMAX ngày mai: MAE 2,57 °C (persistence 2,82; khí hậu 3,80).
- KMeans k = 6, silhouette 0,40.
- Tăng tốc 3,73 lần khi tăng từ 2 lên 12 core (workload rút gọn).

Số liệu gốc của mọi lần chạy nằm sẵn trong `results/runs/*/metrics.json`, nên có thể xem kết quả mà không cần chạy lại.

## Cấu trúc

| Thư mục                 | Nội dung                                                                                                                                                                               |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jobs/ghcn_pipeline.py` | Pipeline PySpark (các stage etl, profile, format, normals, anomaly, trend, heatwave, models, kmeans)                                                                                   |
| `k8s/`                  | Manifest PVC (`storage.yaml`, `spark-events.yaml`), Job cài thư viện và tải dữ liệu (`setup-job.yaml`), pod shell (`shell-pod.yaml`)                                                   |
| `scripts/`              | Tải dữ liệu, sinh SparkApplication (`sparkapp.py`), chạy một lần (`run_app.sh`), thí nghiệm scaling (`scaling.sh`), lấy kết quả về (`fetch_results.sh`), vẽ biểu đồ (`make_charts.py`) |
| `results/`              | `metrics.json` từng lần chạy, CSV kết quả xuất ra, `registered_executors.txt`                                                                                                          |
| `report/charts/`        | Biểu đồ và bảng dùng cho báo cáo                                                                                                                                                       |

## Chạy lại trên cluster Kubernetes

### Yêu cầu

- `kubectl` và một cluster Kubernetes của bạn. Pipeline dùng tên namespace `spark-jobs`.
- Storage class hỗ trợ `ReadWriteMany`. Các manifest đang ghi `longhorn`; nếu cluster dùng loại khác, sửa `storageClassName` trong `k8s/storage.yaml` và `k8s/spark-events.yaml`.
- Dung lượng: khoảng 35 GiB cho volume dữ liệu (dữ liệu thô 14,5 GB, Parquet 8,8 GB và kết quả).
- Tài nguyên cho lần chạy đầy đủ: 6 executor × 2 core, mỗi executor 2 GB + 1,25 GB overhead, driver 2 GB (tổng khoảng 20 GB RAM và 13 core).
- Spark Operator bản hỗ trợ Spark 4.0, với service account `spark-operator-spark` trong namespace `spark-jobs`. Ví dụ cài bằng Helm (bỏ qua nếu cluster đã có):

```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-operator spark-operator/spark-operator \
  -n spark-operator --create-namespace --set "spark.jobNamespaces={spark-jobs}"
```

- Cluster truy cập được Docker Hub (image `apache/spark:4.0.4`, `python:3.10-slim`) và bucket công khai `noaa-ghcn-pds` trên AWS S3.

### Bước 1. Chuẩn bị kubeconfig

Các script đọc `./kubeconfig.yaml` ở thư mục gốc repo. Tệp này chứa token nên không được đưa lên git (đã nằm trong `.gitignore`). Hãy copy kubeconfig của bạn vào đó:

```bash
cp ~/.kube/config kubeconfig.yaml
```

### Bước 2. Tạo namespace và volume

```bash
export KUBECONFIG=$PWD/kubeconfig.yaml
kubectl create namespace spark-jobs
kubectl apply -f k8s/storage.yaml -f k8s/spark-events.yaml
```

### Bước 3. Cài thư viện Python và tải dữ liệu GHCN-Daily

```bash
kubectl -n spark-jobs create configmap ghcn-setup-scripts --from-file=scripts/download_ghcn.py
kubectl apply -f k8s/setup-job.yaml
kubectl -n spark-jobs logs -f job/ghcn-setup      # chờ đến khi Job hoàn tất
kubectl apply -f k8s/shell-pod.yaml               # pod trợ giúp để lấy kết quả
```

Job tải 265 tệp CSV.gz (khoảng 14,5 GB) vào `/data/raw` và có thể chạy lại nếu bị ngắt (bỏ qua tệp đã đủ dung lượng).

### Bước 4. Kiểm tra nhanh (vài phút)

Chỉ chạy stage ETL cho 2 năm, ghi ra thư mục tạm rồi xóa:

```bash
scripts/run_app.sh ghcn-smoke 2 --stages etl --etl-years 2024-2025 \
  --etl-out /data/scratch/smoke --cleanup-etl
```

### Bước 5. Chạy toàn bộ pipeline

```bash
scripts/run_app.sh ghcn-full 6 --max-stations 3000
```

Cú pháp là `run_app.sh TÊN SỐ_EXECUTOR [tham số pipeline]`. Mỗi executor có 2 core. Lần chạy đầy đủ mất khoảng 50 phút và ghi Parquet vào `/data/lake/daily`, kết quả vào `/data/runs/ghcn-full` trên volume. Log driver và metrics được lưu về `results/logs/` và `results/runs/`. Các tham số khác của pipeline (`--stages`, `--k`, `--model-partitions`, ...) xem ở phần `add_argument` cuối tệp `jobs/ghcn_pipeline.py`.

### Bước 6. Thí nghiệm scaling (tùy chọn)

Cần chạy xong bước 5 trước vì các stage phân tích đọc Parquet lake. Thí nghiệm dùng workload rút gọn (ETL 12 năm 2014–2025, mô hình cho 800 trạm) với 6, 4, 2, 1 executor:

```bash
scripts/scaling.sh 6 4 2 1
```

Mỗi cấu hình ghi một lần chạy tên `ghcn-scale-e<số executor>`. Lần chạy với 1 executor chậm nhất (khoảng 1 giờ).

### Bước 7. Lấy kết quả và dựng biểu đồ

```bash
scripts/fetch_results.sh                  # chép metrics và CSV từ volume về results/
pip install matplotlib pandas numpy
python3 scripts/make_charts.py            # dựng lại biểu đồ trong report/charts/
```

Bước dựng biểu đồ chỉ cần thư mục `results/` có sẵn trong repo, không cần cluster.

### Lưu ý

- `scripts/sparkapp.py` mặc định tránh node `kiet-lab-rke2-3` (node lỗi mount Longhorn trên cluster của nhóm). Trên cluster khác, đặt `export SPARK_EXCLUDE_NODES=""` trước khi chạy.
- Có thể thêm cấu hình Spark bằng biến môi trường, ví dụ `SPARK_EXTRA_CONF="spark.sql.shuffle.partitions=256"`.
- Số liệu thời gian phụ thuộc cấu hình cluster, nên kết quả chạy lại sẽ khác con số trong báo cáo.

## Nếu thiếu hoặc lỗi

| Tình huống                                                         | Cách xử lý                                                                                                                                                                                                                             |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Không có cluster Kubernetes                                        | Không cần chạy lại: xem số liệu trong `results/runs/*/metrics.json` và biểu đồ trong `report/charts/`. Dựng lại biểu đồ bằng `python3 scripts/make_charts.py` (chỉ cần Python, matplotlib, pandas, numpy).                             |
| `run_app.sh` báo không tìm thấy kubeconfig hoặc không kết nối được | Kiểm tra có tệp `kubeconfig.yaml` ở thư mục gốc repo (Bước 1) và `kubectl -n spark-jobs get pods` chạy được.                                                                                                                           |
| Pod driver kẹt `Pending` hoặc báo không mount được volume          | Kiểm tra đã tạo đủ hai PVC `ghcn-data` và `spark-events` (`kubectl -n spark-jobs get pvc`), và `storageClassName` có tồn tại trên cluster (`kubectl get storageclass`).                                                                |
| Lỗi thiếu service account `spark-operator-spark`                   | Cài Spark Operator cho namespace `spark-jobs` (mục Yêu cầu), hoặc đổi tên service account trong `scripts/sparkapp.py` cho khớp cluster.                                                                                                |
| Pod không được xếp lịch vì node                                    | Đặt `export SPARK_EXCLUDE_NODES=""` rồi chạy lại.                                                                                                                                                                                      |
| Stage báo không có dữ liệu trong `/data/raw` hoặc `/data/lake`     | Chưa chạy xong Bước 3 (tải dữ liệu) hoặc stage `etl` ở Bước 5. Các stage phân tích đọc Parquet lake do `etl` tạo ra, nên phải có lake trước.                                                                                           |
| `fetch_results.sh` hoặc `kubectl exec ghcn-shell` lỗi              | Pod trợ giúp chưa có: chạy `kubectl apply -f k8s/shell-pod.yaml` rồi thử lại.                                                                                                                                                          |
| Không đủ tài nguyên cho 6 executor                                 | Chạy với số executor nhỏ hơn, ví dụ `scripts/run_app.sh ghcn-full 2 --max-stations 3000`. Kết quả phân tích gần như giống nhau, chỉ thời gian chạy lâu hơn nhiều (thí nghiệm scaling cho thấy 2 core chậm gấp khoảng 3,7 lần 12 core). |
| Cần chạy nhanh để thử                                              | Dùng Bước 4, hoặc giới hạn stage và số năm: `--stages etl --etl-years 2024-2025`.                                                                                                                                                      |
| Tham số lần chạy gốc không được lưu lại                            | Báo cáo dùng `--max-stations 3000` (suy ra từ `metrics.json`); các tham số khác để mặc định. Chạy với tham số khác vẫn được nhưng số liệu có thể lệch nhẹ so với báo cáo.                                                              |
