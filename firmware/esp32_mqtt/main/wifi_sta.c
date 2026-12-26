#include "wifi_sta.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_wifi.h"
#include "freertos/FreeRTOS.h"
#include "freertos/event_groups.h"
#include "freertos/semphr.h"

static const char *TAG = "wifi_sta";
static EventGroupHandle_t events;
static esp_netif_t *sta_netif;
static SemaphoreHandle_t scan_lock;
static volatile bool want_connect;
static volatile bool scanning;
static char cur_ssid[33];
#define IP_BIT BIT0

static void on_wifi(void *arg, esp_event_base_t base, int32_t id, void *data) {
    (void)arg;
    if (base == WIFI_EVENT && id == WIFI_EVENT_STA_START) {
        if (want_connect) {
            esp_wifi_connect();
        }
    } else if (base == WIFI_EVENT && id == WIFI_EVENT_STA_DISCONNECTED) {
        xEventGroupClearBits(events, IP_BIT);
        if (want_connect && !scanning) {
            ESP_LOGW(TAG, "disconnected, reconnecting");
            esp_wifi_connect();
        }
    } else if (base == IP_EVENT && id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *e = (ip_event_got_ip_t *)data;
        ESP_LOGI(TAG, "got ip " IPSTR, IP2STR(&e->ip_info.ip));
        xEventGroupSetBits(events, IP_BIT);
    }
}

static void fill_config(wifi_config_t *wifi, const char *ssid, const char *pass) {
    memset(wifi, 0, sizeof *wifi);
    strlcpy((char *)wifi->sta.ssid, ssid ? ssid : "", sizeof wifi->sta.ssid);
    strlcpy((char *)wifi->sta.password, pass ? pass : "", sizeof wifi->sta.password);
    wifi->sta.threshold.authmode = WIFI_AUTH_OPEN;
    wifi->sta.scan_method = WIFI_ALL_CHANNEL_SCAN;
    wifi->sta.sort_method = WIFI_CONNECT_AP_BY_SIGNAL;
}

void wifi_sta_start(const char *ssid, const char *pass) {
    wifi_init_config_t init = WIFI_INIT_CONFIG_DEFAULT();
    wifi_config_t wifi;
    events = xEventGroupCreate();
    scan_lock = xSemaphoreCreateMutex();
    sta_netif = esp_netif_create_default_wifi_sta();
    ESP_ERROR_CHECK(esp_wifi_init(&init));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(WIFI_EVENT, ESP_EVENT_ANY_ID, on_wifi, NULL, NULL));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(IP_EVENT, IP_EVENT_STA_GOT_IP, on_wifi, NULL, NULL));
    fill_config(&wifi, ssid, pass);
    strlcpy(cur_ssid, ssid ? ssid : "", sizeof cur_ssid);
    want_connect = cur_ssid[0] != '\0';
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi));
    ESP_ERROR_CHECK(esp_wifi_start());
    if (want_connect) {
        ESP_LOGI(TAG, "joining SSID %s", cur_ssid);
    } else {
        ESP_LOGW(TAG, "no Wi-Fi SSID configured yet; waiting for USB control (web dashboard)");
    }
}

int wifi_sta_connect(const char *ssid, const char *pass) {
    wifi_config_t wifi;
    if (ssid == NULL || ssid[0] == '\0') {
        return -1;
    }
    want_connect = false; /* suppress auto-reconnect from the disconnect below */
    scanning = true;
    esp_wifi_disconnect();
    fill_config(&wifi, ssid, pass);
    esp_err_t err = esp_wifi_set_config(WIFI_IF_STA, &wifi);
    scanning = false;
    if (err != ESP_OK) {
        want_connect = cur_ssid[0] != '\0';
        if (want_connect) {
            esp_wifi_connect();
        }
        ESP_LOGE(TAG, "set_config failed: %s", esp_err_to_name(err));
        return -1;
    }
    strlcpy(cur_ssid, ssid, sizeof cur_ssid);
    xEventGroupClearBits(events, IP_BIT);
    want_connect = true;
    err = esp_wifi_connect();
    ESP_LOGI(TAG, "switching to SSID %s", cur_ssid);
    return (err == ESP_OK || err == ESP_ERR_WIFI_CONN) ? 0 : -1;
}

const char *wifi_sta_ssid(void) {
    return cur_ssid;
}

void wifi_sta_get_info(bool *connected, char *ip_buf, size_t ip_len, int *rssi) {
    bool up = wifi_sta_has_ip();
    if (connected) {
        *connected = up;
    }
    if (ip_buf && ip_len) {
        ip_buf[0] = '\0';
        esp_netif_ip_info_t info;
        if (up && sta_netif && esp_netif_get_ip_info(sta_netif, &info) == ESP_OK) {
            snprintf(ip_buf, ip_len, IPSTR, IP2STR(&info.ip));
        }
    }
    if (rssi) {
        wifi_ap_record_t ap;
        *rssi = 0;
        if (up && esp_wifi_sta_get_ap_info(&ap) == ESP_OK) {
            *rssi = ap.rssi;
        }
    }
}

static const char *auth_name(wifi_auth_mode_t m) {
    switch (m) {
    case WIFI_AUTH_OPEN: return "OPEN";
    case WIFI_AUTH_WEP: return "WEP";
    case WIFI_AUTH_WPA_PSK: return "WPA";
    case WIFI_AUTH_WPA2_PSK: return "WPA2";
    case WIFI_AUTH_WPA_WPA2_PSK: return "WPA/WPA2";
    case WIFI_AUTH_WPA2_ENTERPRISE: return "WPA2-ENT";
    case WIFI_AUTH_WPA3_PSK: return "WPA3";
    case WIFI_AUTH_WPA2_WPA3_PSK: return "WPA2/WPA3";
    default: return "OTHER";
    }
}

int wifi_sta_scan(wifi_scan_item_t *items, int max_items) {
    uint16_t num = 0;
    int count = 0;
    wifi_scan_config_t sc = {0};
    if (scan_lock) {
        xSemaphoreTake(scan_lock, portMAX_DELAY);
    }
    scanning = true;
    esp_err_t err = esp_wifi_scan_start(&sc, true);
    scanning = false;
    if (err != ESP_OK) {
        ESP_LOGW(TAG, "scan failed: %s", esp_err_to_name(err));
        if (want_connect && !wifi_sta_has_ip()) {
            esp_wifi_connect();
        }
        if (scan_lock) {
            xSemaphoreGive(scan_lock);
        }
        return -1;
    }
    esp_wifi_scan_get_ap_num(&num);
    if (num > 40) {
        num = 40;
    }
    wifi_ap_record_t *recs = NULL;
    if (num > 0) {
        recs = calloc(num, sizeof *recs);
        if (recs == NULL) {
            esp_wifi_clear_ap_list();
            num = 0;
        } else if (esp_wifi_scan_get_ap_records(&num, recs) != ESP_OK) {
            num = 0;
        }
    }
    for (int i = 0; recs && i < num; i++) {
        const char *ssid = (const char *)recs[i].ssid;
        if (ssid[0] == '\0') {
            continue;
        }
        int found = -1;
        for (int j = 0; j < count; j++) {
            if (strncmp(items[j].ssid, ssid, sizeof items[j].ssid) == 0) {
                found = j;
                break;
            }
        }
        if (found >= 0) {
            if (recs[i].rssi > items[found].rssi) {
                items[found].rssi = recs[i].rssi;
                strlcpy(items[found].auth, auth_name(recs[i].authmode), sizeof items[found].auth);
            }
            continue;
        }
        if (count < max_items) {
            strlcpy(items[count].ssid, ssid, sizeof items[count].ssid);
            items[count].rssi = recs[i].rssi;
            strlcpy(items[count].auth, auth_name(recs[i].authmode), sizeof items[count].auth);
            count++;
        } else if (count > 0) {
            int weak = 0;
            for (int j = 1; j < count; j++) {
                if (items[j].rssi < items[weak].rssi) {
                    weak = j;
                }
            }
            if (recs[i].rssi > items[weak].rssi) {
                strlcpy(items[weak].ssid, ssid, sizeof items[weak].ssid);
                items[weak].rssi = recs[i].rssi;
                strlcpy(items[weak].auth, auth_name(recs[i].authmode), sizeof items[weak].auth);
            }
        }
    }
    free(recs);
    for (int i = 1; i < count; i++) {
        wifi_scan_item_t key = items[i];
        int j = i - 1;
        while (j >= 0 && items[j].rssi < key.rssi) {
            items[j + 1] = items[j];
            j--;
        }
        items[j + 1] = key;
    }
    if (want_connect && !wifi_sta_has_ip()) {
        esp_wifi_connect();
    }
    if (scan_lock) {
        xSemaphoreGive(scan_lock);
    }
    ESP_LOGI(TAG, "scan done: %d networks", count);
    return count;
}

bool wifi_sta_wait_ip(uint32_t timeout_ms) {
    EventBits_t bits = xEventGroupWaitBits(events, IP_BIT, pdFALSE, pdTRUE, pdMS_TO_TICKS(timeout_ms));
    return (bits & IP_BIT) != 0;
}

bool wifi_sta_has_ip(void) {
    return events != NULL && (xEventGroupGetBits(events) & IP_BIT) != 0;
}
