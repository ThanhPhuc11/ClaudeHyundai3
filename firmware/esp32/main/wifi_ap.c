#include "wifi_ap.h"

#include <string.h>

#include "esp_event.h"
#include "esp_netif.h"
#include "esp_wifi.h"
#include "esp_log.h"

static const char *TAG = "wifi_ap";

/* Lab defaults. Change this file to rename the network. WPA2 needs 8+ characters. */
static const char SSID[] = "relay-ap";
static const char PASSWORD[] = "relay-bridge";

void wifi_ap_start(void) {
    wifi_init_config_t init = WIFI_INIT_CONFIG_DEFAULT();
    wifi_config_t wifi = {0};
    esp_netif_create_default_wifi_ap();
    ESP_ERROR_CHECK(esp_wifi_init(&init));
    memcpy(wifi.ap.ssid, SSID, sizeof SSID);
    memcpy(wifi.ap.password, PASSWORD, sizeof PASSWORD);
    wifi.ap.ssid_len = sizeof SSID - 1;
    wifi.ap.channel = 1;
    wifi.ap.max_connection = 4;
    wifi.ap.authmode = WIFI_AUTH_WPA2_PSK;
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_AP));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_AP, &wifi));
    ESP_ERROR_CHECK(esp_wifi_start());
    ESP_LOGI(TAG, "AP %s at 192.168.4.1", SSID);
}
