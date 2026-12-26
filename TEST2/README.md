# TEST2: A <-> EMQX Cloud Serverless (TLS 8883) <-> ESP32-S3 <-> B (macOS)

Máy A chạy một HTTP proxy ở \`127.0.0.1:8080\`. Proxy đóng gói request thành frame \`REL1\`
(đúng định dạng mà \`relay_bridge.session\` đọc) rồi publish lên topic \`relay/<dev>/req\`.
ESP32-S3 nhận qua MQTT/TLS, chuyển nguyên byte sang cổng **native USB** cho máy B.
Máy B chạy \`relay-bridge\` (hoặc \`run_b.py --mock\`), trả lời bằng frame \`REL1\` đi ngược lại
qua \`relay/<dev>/res\`. API key thật chỉ nằm ở máy B.

TEST1, \`firmware/esp32\`, \`firmware/src\`, \`firmware/host\` và \`bridge/\` không bị sửa.

| File | Vai trò |
|---|---|
| \`TEST2/proxy_a.py\` | Máy A: HTTP/1.1 proxy \`127.0.0.1:8080\` <-> MQTT |
| \`TEST2/sim_esp32_mqtt.py\` | Bước 2A: giả lập ESP32 (MQTT <-> TCP), chưa cần nạp mạch |
| \`TEST2/run_b.py\` | Máy B trên macOS: \`--mock\` (mặc định) hoặc \`--base-url\` thật |
| \`TEST2/mqtt_common.py\` | Dùng chung: đọc \`.env\`, tạo client MQTT/TLS, bộ gom publish |
| \`TEST2/test_test2.py\` | Unit test + end-to-end với broker MQTT giả trong bộ nhớ |
| \`TEST2/.env.example\` | Mẫu cấu hình cho \`TEST2/.env\` |
| \`firmware/esp32_mqtt/\` | Firmware ESP-IDF 5.4.1: Wi-Fi STA + esp-mqtt + TinyUSB CDC |

Mỗi chiều gom dữ liệu khoảng 120 ms (tối đa 8 KB mỗi publish ở A, 4 KB ở ESP32/simulator),
và hai lần publish cách nhau ít nhất 120 ms, nên luôn dưới giới hạn 10 publish/giây của Serverless.
Đổi lại, mỗi chiều cộng thêm khoảng 120 ms độ trễ.

## 1. Cấu hình

\`\`\`bash
cd ~/Desktop/AI/ClaudeHyundai3
.venv/bin/pip install 'paho-mqtt>=2'        # đã cài nếu làm theo hướng dẫn trước
cp TEST2/.env.example TEST2/.env            # điền EMQX_HOST, EMQX_USERNAME, EMQX_PASSWORD
cp firmware/esp32_mqtt/sdkconfig.local.example firmware/esp32_mqtt/sdkconfig.local
\`\`\`

Điền vào \`firmware/esp32_mqtt/sdkconfig.local\`: tên/mật khẩu Wi-Fi, \`CONFIG_RELAY_MQTT_URI="mqtts://<address>:8883"\`,
user/password MQTT, \`CONFIG_RELAY_DEVICE_ID="dev1"\`. \`sdkconfig.local\` chỉ được đọc khi chưa có \`sdkconfig\`,
nên sau khi sửa phải build lại như sau:

\`\`\`bash
rm -f firmware/esp32_mqtt/sdkconfig
bash -lc 'export PATH="/tmp/py314:$PATH"; hash -r; source ~/esp/esp-idf/export.sh && idf.py -C firmware/esp32_mqtt build'
\`\`\`

(Nếu \`/tmp/py314\` không còn, tạo lại: \`mkdir -p /tmp/py314 && ln -sf /opt/homebrew/bin/python3.14 /tmp/py314/python3\`.)
Cách khác: \`idf.py -C firmware/esp32_mqtt menuconfig\` -> **Relay MQTT bridge (TEST2)**.

## 2. Bước 2A: chưa cần ESP32, dùng EMQX Cloud thật

Mở 3 terminal trong \`~/Desktop/AI/ClaudeHyundai3\`:

\`\`\`bash
# Terminal 1 - giả lập ESP32 (TCP 9000 cho phía B)
.venv/bin/python TEST2/sim_esp32_mqtt.py

# Terminal 2 - máy B, chế độ mock (không cần RELAY_API_KEY)
.venv/bin/python TEST2/run_b.py --mock --tcp-port 9000

# Terminal 3 - máy A
.venv/bin/python TEST2/proxy_a.py
\`\`\`

Thử từ terminal 4:

\`\`\`bash
curl -i http://127.0.0.1:8080/v1/messages -H 'content-type: application/json' -d '{"hello":"test2"}'
curl -N http://127.0.0.1:8080/stream        # SSE: các dòng "data: TEST2 mock stream i/5" hiện dần
\`\`\`

Khi mock đã chạy ổn, có thể đổi B sang API thật: \`RELAY_API_KEY=... .venv/bin/python TEST2/run_b.py --tcp-port 9000 --base-url https://api.anthropic.com\`.

## 3. Bước 2B: ESP32-S3 thật (Mac này đóng cả vai A lẫn B)

Nạp firmware qua **cổng UART (CH343, VID 0x1A86)**, không nạp qua cổng USB native.
Tìm cổng bằng \`.venv/bin/python -m serial.tools.list_ports -v\`. Luôn giữ \`--flash_size detect\` (board 16 MB).

\`\`\`bash
cd ~/Desktop/AI/ClaudeHyundai3/firmware/esp32_mqtt/build
/Users/phucmt/.espressif/python_env/idf5.4_py3.14_env/bin/python -m esptool --chip esp32s3 \
  -p /dev/cu.usbmodemXXXX -b 460800 --before default_reset --after hard_reset \
  write_flash --flash_mode dio --flash_freq 80m --flash_size detect \
  0x0 bootloader/bootloader.bin 0x8000 partition_table/partition-table.bin 0x10000 relay_mqtt.bin
\`\`\`

Xem log qua cổng UART: \`idf.py -C firmware/esp32_mqtt -p <cổng UART> monitor\` (thoát bằng Ctrl-]).
Log cần thấy \`got ip ...\`, \`MQTT connected, subscribe relay/dev1/req\`.

Sau đó cắm **cổng native USB (VID 0x303A, PID 0x4001)** vào Mac:

\`\`\`bash
# Terminal B: tự tìm cổng VID 0x303A
.venv/bin/python TEST2/run_b.py --mock
# Terminal A
.venv/bin/python TEST2/proxy_a.py
# Terminal thử
curl -i http://127.0.0.1:8080/
curl -N http://127.0.0.1:8080/stream
\`\`\`

Claude Code:

\`\`\`bash
ANTHROPIC_BASE_URL=http://127.0.0.1:8080 ANTHROPIC_API_KEY=dummy claude
\`\`\`

Lúc này B phải chạy với \`--base-url https://api.anthropic.com\` và có \`RELAY_API_KEY\`.
Khi có máy B thật, chỉ cần cắm native USB sang máy đó và chạy \`run_b.py\` (hoặc \`relay-bridge\`) bên đó.

## Dashboard web local

```bash
cd ~/Desktop/AI/ClaudeHyundai3
nohup .venv/bin/python TEST2/dashboard.py >/tmp/test2_dashboard.log 2>&1 &
open http://127.0.0.1:8088
```

Dashboard tự khởi động `proxy_a.py --listen 127.0.0.1:8080` và `run_b.py --mock` (tự tìm cổng native USB VID 0x303A).
Trên trang có nút Start / Stop / Restart cho từng tiến trình, và chọn chế độ máy B: `--mock`, `--base-url` (cần `RELAY_API_KEY`
trong môi trường) hoặc `--tcp-port` (bước 2A). Có nút gửi nhanh `GET /`, `POST /v1/messages`, `GET /stream (SSE)`,
ô sửa method/path/headers/body; response và từng chunk SSE hiện dần theo thời gian thực. Lịch sử (tối đa 200 request)
bấm vào để xem chi tiết request/response. Khung log hiện stdout/stderr của Proxy A và Máy B, lọc theo nguồn, tự cuộn, xóa.
Request từ `curl` hay Claude Code vào cổng 8080 cũng hiện trong log dạng `[proxy-a] POST /v1/messages -> 200 (1180 ms)`.

Dashboard chỉ lắng nghe `127.0.0.1` và không hiển thị `EMQX_PASSWORD` / `RELAY_API_KEY`.
Tùy chọn: `--port 8088`, `--proxy-port 8080`, `--no-autostart`, `--b-mode mock|base_url|tcp`.

Dừng (cũng dừng luôn proxy A và máy B do dashboard quản lý):

```bash
pkill -f TEST2/dashboard.py
```

## Test tự động

\`\`\`bash
.venv/bin/pytest bridge/tests tests/e2e TEST2/test_test2.py TEST2/test_dashboard.py -q
\`\`\`

## Lưu ý

- Bất kỳ ai biết user/password MQTT và device id đều publish được vào \`relay/<dev>/req\`. Đây mới là bản thí điểm;
  nên đặt Authorization theo topic trên EMQX Cloud trước khi dùng thật.
- Nếu client HTTP ngắt giữa chừng, proxy gửi frame \`ERROR\` cho req_id đó để B bỏ request.
- Nếu B không chạy, proxy trả 504 sau \`--response-timeout\` (mặc định 600 s).
- \`relay_mqtt.bin\` khoảng 975 KB, partition app 1 MB (còn khoảng 7%).
