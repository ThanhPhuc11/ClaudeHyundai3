/* TEST2: binary bridge between EMQX (MQTT over TLS) and the native USB CDC link to machine B.
 *
 *   relay/<device>/req  --MQTT--> ESP32 --USB CDC--> B
 *   relay/<device>/res  <--MQTT-- ESP32 <--USB CDC-- B
 *
 * Bytes are forwarded untouched; REL1 framing is handled by A and B.
 * USB -> MQTT is batched: flush at 4096 bytes or 120 ms after the first buffered byte.
 *
 * Control channel (native USB, local to ESP32, never forwarded to EMQX):
 *   CTRL_CMD    = 8, req_id 0, JSON  B -> ESP32   get_net_status | wifi_scan | set_wifi | set_sim
 *   CTRL_STATUS = 9, req_id 0, JSON  ESP32 -> B
 * USB RX is parsed into complete REL1 frames; type 8 / req_id 0 frames are handled here,
 * every other frame is passed on to the MQTT batch exactly as before.
 */

#include "net_cfg.h"
#include "usb_cdc.h"
#include "wifi_sta.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cJSON.h"
#include "esp_crt_bundle.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_system.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "mqtt_client.h"
#include "nvs_flash.h"

static const char *TAG = "relay_mqtt";

#define BATCH_FLUSH_BYTES 4096
/* USB CDC write chunk: matches CONFIG_TINYUSB_CDC_TX_BUFSIZE (4096). */
#define USB_WRITE_CHUNK 4096
/* esp-mqtt buffers: 32 KiB RX so 32 KiB publishes arrive whole; 8 KiB TX is enough for B -> A. */
#define MQTT_RX_BUFFER 32768
#define MQTT_TX_BUFFER 8192
#define BATCH_CAP 8192
#define BATCH_WINDOW_US (120 * 1000)
#define MIN_PUB_GAP_US (120 * 1000)

#define REL1_HEADER 16
#define REL1_MAX_PAYLOAD 16384
#define CTRL_CMD 8
#define CTRL_STATUS 9
#define SCAN_MAX 12

/* Static, never on the 3584-byte main task stack. */
static uint8_t batch[BATCH_CAP];
static size_t batch_len;
static int64_t batch_first_us;
static int64_t last_pub_us;

static uint8_t rx_parse[REL1_HEADER + REL1_MAX_PAYLOAD + 1024];
static size_t rx_parse_len;
static uint8_t ctrl_frame[REL1_HEADER + 4096];
static wifi_scan_item_t scan_items[SCAN_MAX];

static LinkOps usb;
static SemaphoreHandle_t usb_tx_lock;
static esp_mqtt_client_handle_t mqtt;
static volatile bool mqtt_up;
static bool mqtt_started;
static char topic_req[96];
static char topic_res[96];
static char client_id[64];

static void usb_write_all(const uint8_t *data, size_t n) {
    size_t off = 0;
    int stalls = 0;
    if (usb_tx_lock) {
        xSemaphoreTake(usb_tx_lock, portMAX_DELAY);
    }
    while (off < n) {
        size_t wrote = 0;
        /* usb_cdc write queues up to USB_WRITE_CHUNK bytes and reports failure only
           when nothing could be queued, so retry the remainder safely. */
        size_t take = n - off;
        if (take > USB_WRITE_CHUNK) {
            take = USB_WRITE_CHUNK;
        }
        if (usb.write(usb.ctx, data + off, take, &wrote) == 0) {
            off += take;
            stalls = 0;
            continue;
        }
        if (++stalls > 200) { /* ~2 s: B not reading, drop the rest */
            ESP_LOGW(TAG, "usb write stalled, dropped %u bytes", (unsigned)(n - off));
            break;
        }
        vTaskDelay(pdMS_TO_TICKS(10) > 0 ? pdMS_TO_TICKS(10) : 1);
    }
    if (usb_tx_lock) {
        xSemaphoreGive(usb_tx_lock);
    }
}

static void mqtt_event(void *arg, esp_event_base_t base, int32_t id, void *data) {
    esp_mqtt_event_handle_t e = (esp_mqtt_event_handle_t)data;
    (void)arg;
    (void)base;
    switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED: {
        int msg_id = esp_mqtt_client_subscribe(mqtt, topic_req, 1);
        mqtt_up = true;
        ESP_LOGI(TAG, "MQTT connected, subscribe %s msg_id=%d, mqtt rx buf=%d tx buf=%d, free heap=%u min free=%u",
                 topic_req, msg_id, MQTT_RX_BUFFER, MQTT_TX_BUFFER,
                 (unsigned)esp_get_free_heap_size(), (unsigned)esp_get_minimum_free_heap_size());
        break;
    }
    case MQTT_EVENT_DISCONNECTED:
        mqtt_up = false;
        ESP_LOGW(TAG, "MQTT disconnected");
        break;
    case MQTT_EVENT_DATA:
        /* A message may arrive in fragments; each fragment is written in order.
           Continuation fragments carry topic_len == 0. */
        if (e->topic_len > 0 &&
            ((size_t)e->topic_len != strlen(topic_req) || strncmp(e->topic, topic_req, e->topic_len) != 0)) {
            break;
        }
        if (e->data_len > 0) {
            usb_write_all((const uint8_t *)e->data, (size_t)e->data_len);
        }
        break;
    case MQTT_EVENT_ERROR:
        if (e->error_handle != NULL) {
            ESP_LOGE(TAG, "MQTT error type=%d tls_esp_err=0x%x tls_stack=0x%x sock_errno=%d",
                     e->error_handle->error_type, e->error_handle->esp_tls_last_esp_err,
                     e->error_handle->esp_tls_stack_err, e->error_handle->esp_transport_sock_errno);
        }
        break;
    default:
        break;
    }
}

static void mqtt_start_once(void) {
    esp_mqtt_client_config_t cfg = {0};
    if (mqtt_started || !wifi_sta_has_ip()) {
        return;
    }
    cfg.broker.address.uri = CONFIG_RELAY_MQTT_URI;
    cfg.broker.verification.crt_bundle_attach = esp_crt_bundle_attach;
    cfg.credentials.username = CONFIG_RELAY_MQTT_USER;
    cfg.credentials.authentication.password = CONFIG_RELAY_MQTT_PASS;
    cfg.credentials.client_id = client_id;
    cfg.buffer.size = MQTT_RX_BUFFER;
    cfg.buffer.out_size = MQTT_TX_BUFFER;
    cfg.session.keepalive = 60;
    mqtt = esp_mqtt_client_init(&cfg);
    if (mqtt == NULL) {
        ESP_LOGE(TAG, "mqtt init failed");
        return;
    }
    ESP_ERROR_CHECK(esp_mqtt_client_register_event(mqtt, ESP_EVENT_ANY_ID, mqtt_event, NULL));
    ESP_ERROR_CHECK(esp_mqtt_client_start(mqtt));
    mqtt_started = true;
    ESP_LOGI(TAG, "broker %s, req %s, res %s", CONFIG_RELAY_MQTT_URI, topic_req, topic_res);
}

/* ------------------------------------------------------------ control */

static uint32_t rd_u32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void wr_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void send_status(cJSON *root) {
    char *txt = cJSON_PrintUnformatted(root);
    if (txt == NULL) {
        return;
    }
    size_t n = strlen(txt);
    if (n > sizeof ctrl_frame - REL1_HEADER) {
        n = sizeof ctrl_frame - REL1_HEADER;
    }
    memcpy(ctrl_frame, "REL1", 4);
    ctrl_frame[4] = 1;
    ctrl_frame[5] = CTRL_STATUS;
    ctrl_frame[6] = 0;
    ctrl_frame[7] = 0;
    wr_u32(ctrl_frame + 8, 0);
    wr_u32(ctrl_frame + 12, (uint32_t)n);
    memcpy(ctrl_frame + REL1_HEADER, txt, n);
    usb_write_all(ctrl_frame, REL1_HEADER + n);
    cJSON_free(txt);
}

static void add_common_status(cJSON *root, const char *cmd, bool ok, const char *message) {
    bool connected = false;
    char ip[20];
    int rssi = 0;
    wifi_sta_get_info(&connected, ip, sizeof ip, &rssi);
    cJSON_AddBoolToObject(root, "ok", ok);
    cJSON_AddStringToObject(root, "cmd", cmd ? cmd : "");
    cJSON_AddStringToObject(root, "uplink", g_net_cfg.uplink);
    cJSON_AddStringToObject(root, "wifi_ssid", wifi_sta_ssid());
    cJSON_AddBoolToObject(root, "wifi_connected", connected);
    cJSON_AddStringToObject(root, "ip", ip);
    cJSON_AddNumberToObject(root, "rssi", rssi);
    cJSON_AddBoolToObject(root, "mqtt_connected", mqtt_up);
    cJSON_AddBoolToObject(root, "sim_installed", false);
    cJSON_AddStringToObject(root, "sim_apn", g_net_cfg.sim_apn);
    cJSON_AddBoolToObject(root, "sim_pin_set", g_net_cfg.sim_pin[0] != '\0');
    cJSON_AddStringToObject(root, "sim_status", "not_installed");
    cJSON_AddStringToObject(root, "message", message ? message : "");
}

static const char *json_str(const cJSON *obj, const char *key) {
    const cJSON *it = cJSON_GetObjectItemCaseSensitive(obj, key);
    return cJSON_IsString(it) ? it->valuestring : NULL;
}

static void handle_ctrl(const uint8_t *payload, size_t len) {
    cJSON *req = cJSON_ParseWithLength((const char *)payload, len);
    cJSON *root = cJSON_CreateObject();
    const char *cmd = req ? json_str(req, "cmd") : NULL;
    if (root == NULL) {
        cJSON_Delete(req);
        return;
    }
    if (cmd == NULL) {
        add_common_status(root, "", false, "invalid control JSON");
    } else if (strcmp(cmd, "get_net_status") == 0) {
        add_common_status(root, cmd, true, "");
    } else if (strcmp(cmd, "wifi_scan") == 0) {
        int n = wifi_sta_scan(scan_items, SCAN_MAX);
        add_common_status(root, cmd, n >= 0, n >= 0 ? "" : "wifi scan failed");
        cJSON *arr = cJSON_AddArrayToObject(root, "networks");
        for (int i = 0; arr && i < n; i++) {
            cJSON *o = cJSON_CreateObject();
            cJSON_AddStringToObject(o, "ssid", scan_items[i].ssid);
            cJSON_AddNumberToObject(o, "rssi", scan_items[i].rssi);
            cJSON_AddStringToObject(o, "auth", scan_items[i].auth);
            cJSON_AddItemToArray(arr, o);
        }
    } else if (strcmp(cmd, "set_wifi") == 0) {
        const char *ssid = json_str(req, "ssid");
        const char *pass = json_str(req, "password");
        if (ssid == NULL || ssid[0] == '\0' || strlen(ssid) > 32) {
            add_common_status(root, cmd, false, "ssid required (1..32 bytes)");
        } else if (pass && strlen(pass) > 64) {
            add_common_status(root, cmd, false, "password too long (max 64 bytes)");
        } else {
            int saved = net_cfg_save_wifi(ssid, pass ? pass : "");
            int rc = wifi_sta_connect(ssid, pass ? pass : "");
            ESP_LOGI(TAG, "set_wifi ssid=%s saved=%d connect=%d", ssid, saved, rc);
            add_common_status(root, cmd, rc == 0, rc == 0 ? (saved == 0 ? "saved, connecting" : "connecting (NVS save failed)")
                                                         : "wifi connect failed");
        }
    } else if (strcmp(cmd, "set_sim") == 0) {
        const char *apn = json_str(req, "apn");
        const char *pin = json_str(req, "pin");
        if (apn == NULL || apn[0] == '\0' || strlen(apn) >= NET_CFG_APN_MAX) {
            add_common_status(root, cmd, false, "apn required");
        } else if (pin && strlen(pin) >= NET_CFG_PIN_MAX) {
            add_common_status(root, cmd, false, "pin too long");
        } else {
            int saved = net_cfg_save_sim(apn, pin ? pin : "");
            ESP_LOGI(TAG, "set_sim apn=%s saved=%d", apn, saved);
            add_common_status(root, cmd, saved == 0, saved == 0 ? "SIM config saved to NVS (SIM module not installed)"
                                                                : "NVS save failed");
        }
    } else {
        add_common_status(root, cmd, false, "unknown cmd");
    }
    send_status(root);
    cJSON_Delete(root);
    cJSON_Delete(req);
}

/* ------------------------------------------------------------ USB RX -> MQTT batch */

static void batch_append(const uint8_t *data, size_t n) {
    if (batch_len == 0) {
        batch_first_us = esp_timer_get_time();
    }
    memcpy(batch + batch_len, data, n);
    batch_len += n;
}

static void flush_batch(void) {
    size_t take = batch_len > BATCH_FLUSH_BYTES ? BATCH_FLUSH_BYTES : batch_len;
    int msg_id;
    if (take == 0) {
        return;
    }
    if (!mqtt_up) {
        return; /* keep buffering until reconnected (bounded by BATCH_CAP) */
    }
    msg_id = esp_mqtt_client_publish(mqtt, topic_res, (const char *)batch, (int)take, 1, 0);
    if (msg_id < 0) {
        ESP_LOGW(TAG, "publish failed");
        return;
    }
    memmove(batch, batch + take, batch_len - take);
    batch_len -= take;
    last_pub_us = esp_timer_get_time();
    batch_first_us = last_pub_us;
}

/* Move complete frames out of rx_parse. Returns false if a data frame cannot fit in the batch yet. */
static bool process_rx_frames(void) {
    for (;;) {
        if (rx_parse_len == 0) {
            return true;
        }
        /* resync: drop bytes until the buffer starts with "REL1" */
        if (rx_parse_len < 4 || memcmp(rx_parse, "REL1", 4) != 0) {
            size_t at = 1;
            bool found = false;
            for (; at + 4 <= rx_parse_len; at++) {
                if (memcmp(rx_parse + at, "REL1", 4) == 0) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                /* keep up to 3 trailing bytes that may start a magic */
                size_t keep = rx_parse_len < 3 ? rx_parse_len : 3;
                /* forward the dropped garbage untouched (old behaviour) */
                size_t drop = rx_parse_len - keep;
                if (drop > 0) {
                    if (batch_len + drop > BATCH_CAP) {
                        return false;
                    }
                    batch_append(rx_parse, drop);
                    memmove(rx_parse, rx_parse + drop, keep);
                    rx_parse_len = keep;
                }
                return true;
            }
            if (batch_len + at > BATCH_CAP) {
                return false;
            }
            batch_append(rx_parse, at);
            memmove(rx_parse, rx_parse + at, rx_parse_len - at);
            rx_parse_len -= at;
            continue;
        }
        if (rx_parse_len < REL1_HEADER) {
            return true;
        }
        uint8_t version = rx_parse[4];
        uint8_t type = rx_parse[5];
        uint32_t req_id = rd_u32(rx_parse + 8);
        uint32_t length = rd_u32(rx_parse + 12);
        if (version != 1 || length > REL1_MAX_PAYLOAD) {
            /* not a valid header: treat first byte as garbage */
            if (batch_len + 1 > BATCH_CAP) {
                return false;
            }
            batch_append(rx_parse, 1);
            memmove(rx_parse, rx_parse + 1, rx_parse_len - 1);
            rx_parse_len -= 1;
            continue;
        }
        size_t total = REL1_HEADER + length;
        if (rx_parse_len < total) {
            return true; /* wait for the rest of the frame */
        }
        if (type == CTRL_CMD && req_id == 0) {
            handle_ctrl(rx_parse + REL1_HEADER, length);
        } else {
            if (batch_len + total > BATCH_CAP) {
                if (batch_len > 0 && mqtt_up) {
                    flush_batch();
                }
                if (batch_len + total > BATCH_CAP) {
                    if (mqtt_up) {
                        return false; /* broker slow: apply back-pressure */
                    }
                    /* MQTT down and batch full: drop data frames so later CTRL_CMD frames
                       (Wi-Fi setup from the dashboard) are still handled. */
                    memmove(rx_parse, rx_parse + total, rx_parse_len - total);
                    rx_parse_len -= total;
                    continue;
                }
            }
            batch_append(rx_parse, total);
        }
        memmove(rx_parse, rx_parse + total, rx_parse_len - total);
        rx_parse_len -= total;
    }
}

static void pump_usb(void) {
    int64_t now;
    for (;;) {
        size_t got = 0;
        size_t room = sizeof rx_parse - rx_parse_len;
        int rc;
        if (room == 0) {
            break;
        }
        if (room > 512) {
            room = 512;
        }
        rc = usb.read(usb.ctx, rx_parse + rx_parse_len, room, &got);
        if (rc != 0 || got == 0) {
            break;
        }
        rx_parse_len += got;
        if (!process_rx_frames()) {
            break;
        }
    }
    process_rx_frames();
    if (batch_len == 0) {
        return;
    }
    now = esp_timer_get_time();
    if (last_pub_us != 0 && now - last_pub_us < MIN_PUB_GAP_US) {
        return; /* stay under 10 publishes/s on EMQX Serverless */
    }
    if (batch_len >= BATCH_FLUSH_BYTES || now - batch_first_us >= BATCH_WINDOW_US) {
        flush_batch();
    }
}

void app_main(void) {
    esp_err_t err = nvs_flash_init();
    if (err == ESP_ERR_NVS_NO_FREE_PAGES || err == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        err = nvs_flash_init();
    }
    ESP_ERROR_CHECK(err);
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());

    snprintf(topic_req, sizeof topic_req, "relay/%s/req", CONFIG_RELAY_DEVICE_ID);
    snprintf(topic_res, sizeof topic_res, "relay/%s/res", CONFIG_RELAY_DEVICE_ID);
    snprintf(client_id, sizeof client_id, "relay-esp32-%s", CONFIG_RELAY_DEVICE_ID);

    usb_tx_lock = xSemaphoreCreateMutex();
    usb_cdc_start();
    usb_cdc_bind(&usb);

    net_cfg_load();
    /* Do not block here: USB control must work even when Wi-Fi is missing or wrong,
       so the web dashboard can always (re)configure Wi-Fi over native USB. */
    wifi_sta_start(g_net_cfg.wifi_ssid, g_net_cfg.wifi_pass);

    for (;;) {
        mqtt_start_once();
        pump_usb();
        vTaskDelay(pdMS_TO_TICKS(10) > 0 ? pdMS_TO_TICKS(10) : 1);
    }
}
