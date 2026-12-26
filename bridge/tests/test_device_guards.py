"""Locks the failures from the first board run.

USB-Serial-JTAG fought TinyUSB and the interrupt watchdog reset the chip.
A 2MB flash line does not match the 16MB board.
The main task stack is 3584 bytes, so the 16KB buffers must not be locals.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_board_defaults_keep_usb_and_flash():
    text = (ROOT / "firmware" / "esp32" / "sdkconfig.defaults").read_text(encoding="utf-8")
    assert "CONFIG_ESP_CONSOLE_UART_DEFAULT=y" in text
    assert "CONFIG_ESP_CONSOLE_SECONDARY_NONE=y" in text
    assert "# CONFIG_USJ_ENABLE_USB_SERIAL_JTAG is not set" in text
    assert "CONFIG_ESPTOOLPY_FLASHSIZE_16MB=y" in text
    assert 'CONFIG_ESPTOOLPY_FLASHSIZE="16MB"' in text
    assert "CONFIG_ESPTOOLPY_FLASHSIZE_2MB=y" not in text


def test_large_buffers_stay_off_the_main_stack():
    wire = (ROOT / "firmware" / "esp32" / "main" / "wire.c").read_text(encoding="utf-8")
    assert "static Sock clients[SLOT_MAX];" in wire
    app = wire.split("void app_main", 1)[1]
    assert "Sock clients" not in app

    router = (ROOT / "firmware" / "src" / "router.c").read_text(encoding="utf-8")
    struct, after = router.split("struct Router", 1)[1].split("};", 1)
    assert "char json[META_JSON_MAX];" in struct
    assert "MetaResponse meta;" in struct
    assert "uint8_t io[2048];" in struct
    assert "char json[" not in after
    assert "MetaResponse meta;" not in after
    assert "uint8_t buf[2048]" not in after

    http = (ROOT / "firmware" / "src" / "http_session.c").read_text(encoding="utf-8")
    reply_end = http.split("int http_session_reply_end", 1)[1]
    assert "malloc(stash_len)" in reply_end
    assert "uint8_t stash[sizeof" not in reply_end
