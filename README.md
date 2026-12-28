# ClaudeHyundai3 - Relay API qua EMQX + ESP32-S3

## Kiến trúc

```
A (Claude Code / curl)
  -> http://127.0.0.1:8080  relay-proxy-a
  -> EMQX Cloud Serverless (MQTT/TLS 8883, topic relay/<dev>/req|res)
  -> ESP32-S3 (Wi-Fi, hoặc SIM data 4G khi lắp module)
  -> native USB (VID 0x303A)
  -> B (macOS / Windows / Linux)  relay-b
  -> Anthropic API (https://api.anthropic.com)
```

API key thật (`RELAY_API_KEY`) chỉ nằm trên máy B. Mỗi request có `req_id` riêng; máy B xử lý nhiều request song song.

## Cài đặt

```bash
cd ~/Desktop/AI/ClaudeHyundai3
python3 -m venv .venv
.venv/bin/pip install setuptools
.venv/bin/pip install -e bridge          # cài relay-proxy-a, relay-b, relay-dashboard, relay-bridge
                                         # (tự cài httpx, pyserial, paho-mqtt, pillow>=10)
cp .env.example .env && chmod 600 .env   # điền EMQX_HOST, EMQX_USERNAME, EMQX_PASSWORD
```

Trên Windows dùng `.venv\Scripts\pip` và `.venv\Scripts\relay-b`.
File `.env` ở thư mục gốc được đọc trước; nếu không có thì dùng `TEST2/.env`.

## Chạy thật

**Máy A** (macOS/Linux), mở proxy local cho Claude Code:

```bash
.venv/bin/relay-proxy-a --listen 127.0.0.1:8080
# hoặc: .venv/bin/python -m relay_bridge.proxy_a
```

Proxy nhận body tới 20 MiB và tự nén ảnh base64 lớn trong `POST /v1/messages` (cạnh dài tối đa 1568 px, JPEG chất lượng 85) trước khi gửi qua EMQX theo gói 30 KiB.
Tắt nén bằng `--no-compress-images`; chỉnh bằng `--image-max-dim`, `--image-quality`; cỡ gói bằng `--batch-bytes` (mặc định 30720).

Cấu hình Claude Code trỏ vào proxy: `ANTHROPIC_BASE_URL=http://127.0.0.1:8080` (đã đặt trong `~/.claude/settings.json` trên máy này).

**Máy B** (macOS hoặc Windows), cắm cổng **native USB** của ESP32-S3:

```bash
# macOS / Linux
RELAY_API_KEY=... .venv/bin/relay-b --base-url https://api.anthropic.com

# Windows (PowerShell)
$env:RELAY_API_KEY="..."; .venv\Scripts\relay-b --base-url https://api.anthropic.com
```

`relay-b` tự tìm cổng native USB theo VID `0x303A` (`/dev/cu.usbmodem...` trên macOS, `COMx` trên Windows; COM10 trở lên được tự thêm tiền tố `\\.\`).
Có thể chỉ định `--port`. Khi rút/cắm lại cáp USB, `relay-b` tự đóng cổng cũ và mở lại.
Chế độ khác: `--mock` (trả lời giả, không cần key), `--agent` (trả lời qua file trong `TEST2/spool`), `--tcp-port 9000` (dùng simulator).

**Dashboard** (tùy chọn, thường chạy trên máy đang cắm ESP32):

```bash
.venv/bin/relay-dashboard --b-mode agent      # hoặc --b-mode mock | base_url
open http://127.0.0.1:8088
```

Dashboard tự khởi động proxy A và máy B, hiện 4 ô luồng dữ liệu trực tiếp
(A <-> EMQX, EMQX <-> ESP32, ESP32 <-> B, B <-> Agent/API), log mới nhất ở trên cùng,
và mục **Mạng ESP32** để quét/kết nối Wi-Fi (nhập SSID + mật khẩu) hoặc lưu cấu hình SIM data 4G qua USB.

## Nạp firmware ESP32-S3

Firmware chính: `firmware/esp32_mqtt/` (Wi-Fi STA + MQTT/TLS + TinyUSB CDC, lưu cấu hình Wi-Fi/SIM trong NVS).
Nạp qua **cổng UART** (không qua cổng native USB). Luôn giữ `--flash_size detect`.

```bash
cd firmware/esp32_mqtt/build
python -m esptool --chip esp32s3 -p <cổng UART> -b 460800 \
  --before default_reset --after hard_reset write_flash \
  --flash_mode dio --flash_freq 80m --flash_size detect \
  0x0 bootloader/bootloader.bin 0x8000 partition_table/partition-table.bin 0x10000 relay_mqtt.bin
```

Sau lần nạp này, đổi Wi-Fi chỉ cần làm trên dashboard, không cần nạp lại.

## Lưu trữ tham khảo

- `firmware/esp32/`: firmware bản cũ chạy chế độ AP, giữ nguyên.
- `TEST1/`: thử nghiệm đầu tiên, giữ nguyên.
- `TEST2/`: bản phát triển qua EMQX. `TEST2/proxy_a.py`, `run_b.py`, `dashboard.py`, `mqtt_common.py` giờ chỉ là shim gọi sang `relay_bridge.*`, nên lệnh cũ (`.venv/bin/python TEST2/dashboard.py`...) và test vẫn chạy. `TEST2/sim_esp32_mqtt.py` là simulator ESP32.

## Test

```bash
.venv/bin/pytest bridge/tests tests/e2e TEST2/test_test2.py TEST2/test_dashboard.py -q
```
