#include "net_cfg.h"

#include <string.h>

#include "esp_log.h"
#include "nvs.h"
#include "sdkconfig.h"

static const char *TAG = "net_cfg";
static const char *NS = "relay_cfg";

net_cfg_t g_net_cfg;

static void copy_str(char *dst, size_t cap, const char *src) {
    if (src == NULL) {
        dst[0] = '\0';
        return;
    }
    strlcpy(dst, src, cap);
}

static void load_str(nvs_handle_t h, const char *key, char *dst, size_t cap) {
    size_t len = cap;
    if (nvs_get_str(h, key, dst, &len) != ESP_OK) {
        dst[0] = '\0';
    }
}

void net_cfg_load(void) {
    nvs_handle_t h;
    memset(&g_net_cfg, 0, sizeof g_net_cfg);
    copy_str(g_net_cfg.uplink, sizeof g_net_cfg.uplink, "wifi");
    copy_str(g_net_cfg.sim_apn, sizeof g_net_cfg.sim_apn, "v-internet");
    if (nvs_open(NS, NVS_READONLY, &h) == ESP_OK) {
        char tmp[NET_CFG_PASS_MAX];
        load_str(h, "uplink", tmp, sizeof tmp);
        if (strcmp(tmp, "sim") == 0 || strcmp(tmp, "wifi") == 0) {
            copy_str(g_net_cfg.uplink, sizeof g_net_cfg.uplink, tmp);
        }
        load_str(h, "wifi_ssid", g_net_cfg.wifi_ssid, sizeof g_net_cfg.wifi_ssid);
        load_str(h, "wifi_pass", g_net_cfg.wifi_pass, sizeof g_net_cfg.wifi_pass);
        load_str(h, "sim_apn", tmp, sizeof tmp);
        if (tmp[0] != '\0') {
            copy_str(g_net_cfg.sim_apn, sizeof g_net_cfg.sim_apn, tmp);
        }
        load_str(h, "sim_pin", g_net_cfg.sim_pin, sizeof g_net_cfg.sim_pin);
        nvs_close(h);
    }
    if (g_net_cfg.wifi_ssid[0] == '\0') {
        copy_str(g_net_cfg.wifi_ssid, sizeof g_net_cfg.wifi_ssid, CONFIG_RELAY_WIFI_SSID);
        copy_str(g_net_cfg.wifi_pass, sizeof g_net_cfg.wifi_pass, CONFIG_RELAY_WIFI_PASS);
    }
    ESP_LOGI(TAG, "uplink=%s wifi_ssid=%s sim_apn=%s", g_net_cfg.uplink, g_net_cfg.wifi_ssid, g_net_cfg.sim_apn);
}

int net_cfg_save_wifi(const char *ssid, const char *pass) {
    nvs_handle_t h;
    esp_err_t err = nvs_open(NS, NVS_READWRITE, &h);
    if (err != ESP_OK) {
        return -1;
    }
    err = nvs_set_str(h, "wifi_ssid", ssid);
    if (err == ESP_OK) {
        err = nvs_set_str(h, "wifi_pass", pass ? pass : "");
    }
    if (err == ESP_OK) {
        err = nvs_set_str(h, "uplink", "wifi");
    }
    if (err == ESP_OK) {
        err = nvs_commit(h);
    }
    nvs_close(h);
    if (err != ESP_OK) {
        return -1;
    }
    copy_str(g_net_cfg.wifi_ssid, sizeof g_net_cfg.wifi_ssid, ssid);
    copy_str(g_net_cfg.wifi_pass, sizeof g_net_cfg.wifi_pass, pass ? pass : "");
    copy_str(g_net_cfg.uplink, sizeof g_net_cfg.uplink, "wifi");
    return 0;
}

int net_cfg_save_sim(const char *apn, const char *pin) {
    nvs_handle_t h;
    esp_err_t err = nvs_open(NS, NVS_READWRITE, &h);
    if (err != ESP_OK) {
        return -1;
    }
    err = nvs_set_str(h, "sim_apn", apn);
    if (err == ESP_OK) {
        err = nvs_set_str(h, "sim_pin", pin ? pin : "");
    }
    if (err == ESP_OK) {
        err = nvs_commit(h);
    }
    nvs_close(h);
    if (err != ESP_OK) {
        return -1;
    }
    copy_str(g_net_cfg.sim_apn, sizeof g_net_cfg.sim_apn, apn);
    copy_str(g_net_cfg.sim_pin, sizeof g_net_cfg.sim_pin, pin ? pin : "");
    return 0;
}
