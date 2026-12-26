#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
    char ssid[33];
    int rssi;
    char auth[12];
} wifi_scan_item_t;

/* Start Wi-Fi STA with the given credentials (empty ssid = stay idle, ready for scan/config).
 * Auto-reconnects forever once an SSID is set. */
void wifi_sta_start(const char *ssid, const char *pass);

/* Reconfigure STA dynamically (no reboot): disconnect old AP, join ssid/pass. */
int wifi_sta_connect(const char *ssid, const char *pass);

/* Current SSID the STA is configured for. */
const char *wifi_sta_ssid(void);

void wifi_sta_get_info(bool *connected, char *ip_buf, size_t ip_len, int *rssi);

/* Blocking scan. Fills up to max_items entries sorted by RSSI desc, deduplicated by SSID.
 * Returns count, or -1 on error. */
int wifi_sta_scan(wifi_scan_item_t *items, int max_items);

bool wifi_sta_wait_ip(uint32_t timeout_ms);

bool wifi_sta_has_ip(void);
