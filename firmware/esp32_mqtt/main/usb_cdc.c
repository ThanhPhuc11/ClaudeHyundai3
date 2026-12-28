#include "usb_cdc.h"

#include <string.h>

#include "freertos/FreeRTOS.h"
#include "freertos/stream_buffer.h"
#include "tinyusb.h"
#include "tusb_cdc_acm.h"
#include "sdkconfig.h"

#define RX_STREAM 8192

static StreamBufferHandle_t rx_stream;

static void on_rx(int itf, cdcacm_event_t *event) {
    uint8_t buf[256];
    size_t n = 0;
    (void)event;
    if (tinyusb_cdcacm_read(itf, buf, sizeof buf, &n) != ESP_OK || n == 0) {
        return;
    }
    xStreamBufferSend(rx_stream, buf, n, 0);
}

void usb_cdc_start(void) {
    const tinyusb_config_t tusb_cfg = {
        .device_descriptor = NULL,
        .string_descriptor = NULL,
        .external_phy = false,
#if (TUD_OPT_HIGH_SPEED)
        .fs_configuration_descriptor = NULL,
        .hs_configuration_descriptor = NULL,
        .qualifier_descriptor = NULL,
#else
        .configuration_descriptor = NULL,
#endif
    };
    tinyusb_config_cdcacm_t acm = {
        .usb_dev = TINYUSB_USBDEV_0,
        .cdc_port = TINYUSB_CDC_ACM_0,
        .rx_unread_buf_sz = 256,
        .callback_rx = on_rx,
        .callback_rx_wanted_char = NULL,
        .callback_line_state_changed = NULL,
        .callback_line_coding_changed = NULL,
    };
    rx_stream = xStreamBufferCreate(RX_STREAM, 1);
    ESP_ERROR_CHECK(tinyusb_driver_install(&tusb_cfg));
    ESP_ERROR_CHECK(tusb_cdc_acm_init(&acm));
}

static int usb_read(void *ctx, uint8_t *data, size_t n, size_t *got) {
    size_t took;
    (void)ctx;
    took = xStreamBufferReceive(rx_stream, data, n, 0);
    if (took == 0) {
        return 1;
    }
    *got = took;
    return 0;
}

static int usb_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote) {
    size_t off = 0;
    (void)ctx;
    while (off < n) {
        size_t take = n - off;
        size_t queued;
        if (take > CONFIG_TINYUSB_CDC_TX_BUFSIZE) {
            take = CONFIG_TINYUSB_CDC_TX_BUFSIZE;
        }
        queued = tinyusb_cdcacm_write_queue(TINYUSB_CDC_ACM_0, data + off, take);
        if (queued == 0) {
            return -1;
        }
        if (tinyusb_cdcacm_write_flush(TINYUSB_CDC_ACM_0, pdMS_TO_TICKS(50)) != ESP_OK) {
            return -1;
        }
        off += queued;
    }
    *wrote = n;
    return 0;
}

void usb_cdc_bind(LinkOps *ops) {
    memset(ops, 0, sizeof *ops);
    ops->read = usb_read;
    ops->write = usb_write;
}
