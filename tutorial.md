# Cầu nối API qua ESP32

Máy A gọi HTTP tới ESP32. ESP32 chuyển request qua cáp USB sang máy B. Máy B gọi API HTTPS thật, rồi trả lời ngược lại. Khóa API chỉ nằm trên máy B. Máy A không chọn được host của API.

Hiện ingress là WiFi do ESP32 phát. Sau này có thể đổi cách máy A vào ESP32. Phần HTTP, khung tin, USB và chương trình trên máy B giữ nguyên. Không có hệ thống plugin. Muốn thay một phần thì sửa đúng module đó và chỗ ghép nó.

```
máy A  --HTTP/1.1-->  ESP32 SoftAP  --USB frame-->  máy B  --HTTPS-->  API
```

Máy A đặt `ANTHROPIC_BASE_URL=http://192.168.4.1` và một khóa giả. Máy B bỏ `x-api-key` và `Authorization` do A gửi, rồi gắn khóa của B. Path, query và header còn lại đi theo. Host của API là cấu hình trên B.

## Các thư mục

| Thư mục | Vai trò |
| --- | --- |
| `firmware/src` | Lõi C dùng chung: khung tin, phiên HTTP, JSON meta, router. Không gọi WiFi, USB hay HTTPS. |
| `firmware/host` | Chạy lõi trên máy dev: bộ nhớ giả và `sim_main` thay ESP32 bằng TCP. |
| `firmware/esp32` | Firmware ESP-IDF: WiFi AP, USB CDC, vòng lặp gắn vào lõi. |
| `contract` | Vector khung tin dùng chung cho test C và Python. |
| `bridge` | Chương trình máy B: đọc USB, gọi HTTPS, trả frame. |
| `tests/e2e` | Một đường đầy đủ qua `sim_main`, và một test phần cứng bị bỏ qua nếu không có mạch. |
| `TEST1` | Bài thử điện thoại và Mac. Mac trả chữ cố định, không gọi API. |

Ba chỗ ghép, không có bộ đăng ký module:

- `firmware/esp32/main/wire.c` gắn WiFi và USB vào router.
- `firmware/host/sim_main.c` gắn hai cổng TCP vào cùng router.
- `bridge/src/relay_bridge/wire.py` gắn cổng COM và HTTPS client.

## Firmware

ESP32-S3 phát WiFi `relay-ap`, mật khẩu `relay-bridge`, kênh 1, địa chỉ `192.168.4.1`, cổng 80. Tối đa 4 máy kết nối. WPA2. Sửa tên mạng trong `firmware/esp32/main/wifi_ap.c`.

Cổng USB native (TinyUSB CDC) mang frame. Không dùng cổng UART có chip CH343 cho frame. Log in ra UART. USB-Serial-JTAG phải tắt, nếu không nó tranh GPIO19/20 với TinyUSB và chip reset liên tục. Các dòng này nằm trong `firmware/esp32/sdkconfig.defaults`.

`wire.c` nghe HTTP, đưa byte vào router. Router gọi lõi. Lõi không biết socket. Link USB trả lời theo hợp đồng: `0` là có dữ liệu, `1` là chưa có, `-1` là lỗi. Hết link thì firmware restart.

Router một luồng. Mỗi kết nối một request đang đi. Không xếp hàng, không thử lại. Body quá 1 MB thì HTTP 413. Đứt USB hoặc đứt phía B thì lỗi ngay. Timeout dự kiến 10 phút là việc của máy B.

Buffer lớn nằm trên heap hoặc BSS. Stack của `app_main` chỉ 3584 byte.

## Khung tin

Header 16 byte, little-endian, magic `REL1` (`52 45 4c 31`), version 1. Loại: request meta, chunk, end, response meta, chunk, end, error. Chunk tối đa 4096 byte. Meta tối đa 16384 byte. Cờ bit 0 trên frame error nghĩa là timeout, ESP32 trả HTTP 504. Lỗi khác trả 502.

Request meta và response meta là JSON gọn: method, path, query, header. Phía trả lời là status và header. ESP32 trả về máy A bằng `Transfer-Encoding: chunked`. Không giữ cả body trên ESP32.

`contract/build_vectors.py` tạo `contract/vectors.json` bằng `struct.pack`. Test C và test Python đọc cùng file đó. Sai magic hoặc sai độ dài thì feed dừng, không nhảy từng byte để tìm lại khung.

## Bridge trên máy B

Gói Python `relay-bridge`. Máy B dự kiến là Windows. Lệnh:

```bash
relay-bridge --port COM5 --base-url https://api.example --timeout 600
```

Khóa lấy từ biến môi trường `RELAY_API_KEY`. Không ghi khóa vào file, không log khóa, không log body.

| Module | Việc |
| --- | --- |
| `frame_codec.py` | Đọc và ghi frame. Cùng quy tắc với lõi C. |
| `serial_link.py` | Cổng COM. Đọc rỗng là chưa có dữ liệu, không phải hết cổng. |
| `sync_link.py` | Bỏ byte rác trước magic `REL1`. Sau magic, codec vẫn từ chối frame hỏng. |
| `tcp_link.py` | Nối TCP tới `sim_main` khi không có mạch. |
| `url_map.py` | Ghép base URL với path và query. Path phải bắt đầu bằng `/`. |
| `key_policy.py` | Bỏ header hop-by-hop, `host`, `content-length`, khóa của A. Gắn `x-api-key` của B. |
| `upstream.py` | `httpx` gọi HTTPS và trả body theo từng chunk. |
| `session.py` | Ghép frame thành một request, gọi upstream, ghi response trở lại. |
| `wire.py` | Ghép cổng COM, `SyncLink`, session và HTTPS. |

Status từ API đi nguyên về máy A, kể cả 403. Body lớn hơn 1 MB thì frame error. Timeout thì frame error với cờ timeout.

## Kiểm tra không cần mạch

Trên Mac, SDK mặc định có thể không link được. Bản đã dùng:

```bash
export SDKROOT=/Applications/Xcode.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX26.2.sdk
cmake -S firmware -B firmware/build-host
cmake --build firmware/build-host
ctest --test-dir firmware/build-host --output-on-failure
```

Ba test C: khung tin, phiên HTTP, router.

Python dùng `.venv`:

```bash
.venv/bin/pytest bridge/tests tests/e2e -q
```

`tests/e2e/test_proxy.py` bật `sim_main`, gửi POST, nhận body stream. `tests/e2e/test_hardware.py` cần `RELAY_AP_IP` và `RELAY_COM`, nếu không thì bị bỏ qua. Bridge phải đang chạy.

Build firmware trên máy Mac này. `idf.py` không có sẵn trên PATH. Shell đăng nhập để Python 3.9 đứng trước, trong khi ESP-IDF 5.4 ở đây dùng Python 3.14.

```bash
mkdir -p /tmp/py314
ln -sf /opt/homebrew/bin/python3.14 /tmp/py314/python3
bash -lc 'export PATH="/tmp/py314:$PATH"; hash -r; source /Users/phucmt/esp/esp-idf/export.sh && cd /Users/phucmt/Desktop/AI/ClaudeHyundai3 && idf.py -C firmware/esp32 build'
```

Kết quả cần có là `firmware/esp32/build/relay.bin`, cùng `bootloader/bootloader.bin` và `partition_table/partition-table.bin` trong thư mục build đó. Nạp bằng `--flash_size detect`. Board này 16MB. Đừng nạp theo dòng 2MB mà `idf.py` có thể in ở cuối log.

## TEST1

TEST1 kiểm tra đường vật lý: điện thoại Android, WiFi do ESP32 phát, USB, máy tính đóng vai máy B. Máy đó trả chữ cố định. Không gọi API, không dùng khóa.

Điện thoại vào WiFi `relay-ap`, mật khẩu `relay-bridge`. Bỏ qua popup mất internet. Chrome mở `http://192.168.4.1/`. Trang phải hiện:

```
TEST1 ok
Dien thoai da toi ESP32. Mac Mini tra loi, khong qua internet.
```

Bài này đã chạy trên Mac Mini. Chưa chạy trên Windows.

Mạch có hai ổ cắm. Một cáp thì chỉ cắm một ổ tại một thời điểm.

| Việc | Ổ cắm | USB VID |
| --- | --- | --- |
| Nạp firmware | UART, chip CH343, tên "USB Single Serial" | `0x1A86` |
| Đưa frame, phục vụ TEST1 | USB native, TinyUSB, serial `123456` | `0x303A` |

Nạp nhầm cổng native thì esptool không vào được bootloader. Phục vụ nhầm cổng UART thì máy tính chỉ thấy log boot, điện thoại không hiện `TEST1 ok`.

Đừng chạy `python TEST1/run.py` cho bài đủ hai ổ cắm. `main()` của file đó tìm một cổng, nạp cổng đó, rồi phục vụ ngay cổng đó. Hai việc này cần hai ổ cắm.

### Làm lại trên Mac

Làm trong thư mục gốc repo.

1. Tạo môi trường, một lần:

```bash
python3 -m venv .venv
.venv/bin/pip install pyserial
```

2. Build firmware bằng lệnh ở mục trên nếu chưa có `firmware/esp32/build/relay.bin`.

3. Cắm cáp vào ổ UART. Xem vendor. `idVendor` = 6790 là `0x1A86`.

```bash
ioreg -p IOUSB -l -w 0 | grep -e "USB Product Name" -e idVendor -e "USB Serial Number"
ls /dev/cu.usbmodem*
```

Ghi đường dẫn vừa hiện, ví dụ `/dev/cu.usbmodem5AB90441531`. Số sau `usbmodem` đổi theo từng lần cắm.

4. Nạp đúng cổng đó. Chạy trong `firmware/esp32/build`. Thay đường dẫn cổng bằng đường dẫn vừa ghi.

```bash
cd /Users/phucmt/Desktop/AI/ClaudeHyundai3/firmware/esp32/build
/Users/phucmt/.espressif/python_env/idf5.4_py3.14_env/bin/python -m esptool \
  --chip esp32s3 -p /dev/cu.usbmodem5AB90441531 -b 460800 \
  --before default_reset --after hard_reset write_flash \
  --flash_mode dio --flash_freq 80m --flash_size detect \
  0x0 bootloader/bootloader.bin \
  0x8000 partition_table/partition-table.bin \
  0x10000 relay.bin
```

Đạt khi esptool in hash verified rồi hard reset. Không thêm `--flash_size 2MB`.

5. Rút cáp khỏi ổ UART. Cắm vào ổ USB native. Chờ cổng mới. `idVendor` = 12346 là `0x303A`. Trên mạch này cổng thường là `/dev/cu.usbmodem1234561`.

6. Chỉ mở cầu nối, không nạp lại. Sửa tên cổng trong lệnh nếu bước 5 ra tên khác.

```bash
cd /Users/phucmt/Desktop/AI/ClaudeHyundai3
.venv/bin/python - << 'PY'
import sys
from pathlib import Path
ROOT = Path(".").resolve()
sys.path.insert(0, str(ROOT / "bridge" / "src"))
sys.path.insert(0, str(ROOT / "TEST1"))
from relay_bridge.sync_link import SyncLink
import run
port = "/dev/cu.usbmodem1234561"
print(f"Mo {port}. Cho dien thoai.", flush=True)
link = SyncLink(run.open_link(port))
try:
    run.serve(link, run.FixedReply(), "http://local.test", "unused")
finally:
    link.close()
PY
```

Process phải đứng ở dòng `Mo ...`. Không được thoát.

7. Làm các bước điện thoại ở đầu mục TEST1.

Đạt khi cả hai việc xảy ra: Mac in `phone -> GET http://local.test/`, và Chrome hiện đúng hai dòng `TEST1 ok`. Process vẫn chạy sau request. Nếu Mac in log `app_main` hoặc `bad frame`, cáp đang ở ổ UART.

### Tạo run_window.py từ run.py

Máy Windows không có sẵn `TEST1/run_window.py`. Agent trên máy đó tự tạo file bằng cách đọc `TEST1/run.py` và chỉ sửa các phần macOS. Phần còn lại giữ nguyên, kể cả câu `TEST1 ok`. Không gọi API internet.

Copy `TEST1/run.py` thành `TEST1/run_window.py`, rồi sửa đúng các chỗ dưới. Đường dẫn esptool và số COM lấy trên máy Windows đang ngồi, không chép từ Mac.

Giữ nguyên:

- `ROOT`, `BUILD`, dòng `sys.path` tới `bridge/src`
- import `SerialLink`, `serve`, `SyncLink`
- `BODY` và class `FixedReply`
- các đối số esptool trong `flash()`: chip `esp32s3`, baud `460800`, `default_reset`, `hard_reset`, `dio`, `80m`, `--flash_size detect`, ba địa chỉ `0x0`, `0x8000`, `0x10000`, và `cwd=BUILD`
- vòng thử 20 lần trong `open_link()`
- lời gọi `serve(link, FixedReply(), "http://local.test", "unused")`

Sửa năm chỗ:

1. `ESPTOOL`. `run.py` gán sẵn `/Users/phucmt/.espressif/python_env/idf5.4_py3.14_env/bin/python`. Trên Windows, mở `%USERPROFILE%\.espressif\python_env\`. Chọn thư mục có tên bắt đầu bằng `idf5.4_`. File cần lấy là `Scripts\python.exe` trong thư mục đó. Chạy `"đường\dẫn\python.exe" -m esptool version`. Có in số phiên bản thì gán đường dẫn đó cho `ESPTOOL`. Không có thì cài ESP-IDF 5.4 trên máy Windows rồi tìm lại. Không điền đường dẫn Mac.

2. `ports()`. Xóa `glob("/dev/cu.usbmodem*")`. Windows không có đường dẫn đó. Thêm `from serial.tools import list_ports`. Mỗi cổng có `port.device` (dạng `COM5`) và `port.vid` (số nguyên, hoặc `None`). Viết hai cách lấy, không gộp chung:
   - cổng nạp: `vid == 0x1A86`
   - cổng phục vụ: `vid == 0x303A`
   In hết cổng đang thấy (`device`, `vid`, `serial_number`, `description`) trước khi chọn, để biết cáp đang ở ổ nào.

3. `wait_port()` và `wait_ready()`. Đừng dùng lại logic "một tên `/dev/cu.usbmodem*` biến mất rồi hiện lại". Trên Windows số COM của UART thường không đổi sau khi nạp, và nó không phải cổng để phục vụ. Xóa cách chờ đó. `main()` chờ cổng `0x1A86`, gọi `flash` với `device` của cổng đó, in câu bảo rút cáp khỏi ổ UART và cắm vào ổ USB native, rồi chờ cổng `0x303A`.

4. `open_link()`. esptool nhận `-p COM5` hoặc `-p COM10`. `SerialLink` với cổng từ COM10 trở lên phải nhận `\\.\COM10`, không nhận `COM10`. COM1 đến COM9 giữ nguyên tên. Đổi tên chỉ ở lúc tạo `SerialLink`.

5. `main()`. Khối hiện tại gọi `wait_port`, `flash`, `wait_ready`, rồi `open_link` trên cùng một biến `port`. Thay bằng hai biến: cổng UART để `flash`, cổng native để `open_link` và `serve`. Thêm cờ `--serve-only`: khi có cờ thì bỏ qua bước nạp, chỉ chờ VID `0x303A` rồi phục vụ. Dùng cờ này khi firmware đã nằm trong chip và chỉ cần chuyển cáp.

Sửa docstring ở đầu file: đây là script Windows, không phải Mac Mini.

Chạy trên Windows, từ gốc repo, sau khi đã build ra `relay.bin` (copy cả thư mục `firmware/esp32/build` từ Mac, hoặc build bằng ESP-IDF trên Windows):

```bat
py -3 -m venv .venv
.venv\Scripts\pip install pyserial
set ESPTOOL_PYTHON=C:\Users\TEN\.espressif\python_env\idf5.4_py3.xx_env\Scripts\python.exe
.venv\Scripts\python TEST1\run_window.py
```

`ESPTOOL_PYTHON` trong lệnh trên chỉ là chỗ để điền. Giá trị thật là đường dẫn đã kiểm tra ở bước 1. Cắm ổ UART trước khi chạy. Khi script in câu chuyển cáp, rút sang ổ USB native. Script phải in `Mo COMx. Cho dien thoai.` và đứng đó.

Điện thoại làm cùng các bước WiFi và Chrome như trên Mac. Đạt khi cửa sổ Python in `phone -> GET http://local.test/` và trang hiện `TEST1 ok`.

Firmware đã nạp rồi thì:

```bat
.venv\Scripts\python TEST1\run_window.py --serve-only
```

Lúc này chỉ cắm ổ USB native.

## Chưa xong

Chưa thử Claude Code với HTTP/1.1. Claude Code có thể đòi HTTPS hoặc HTTP/2. Chưa thử máy B Windows với API thật. Chưa có SIM, TLS trên ESP32, hàng đợi, hay thử lại. Ai đã vào WiFi `relay-ap` thì dùng được khóa trên máy B.
