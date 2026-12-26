#pragma once

#include <stddef.h>

/* TEST2 network config persisted in NVS namespace "relay_cfg".
 * Passwords / PINs are never logged. */

#define NET_CFG_SSID_MAX 33
#define NET_CFG_PASS_MAX 65
#define NET_CFG_APN_MAX 64
#define NET_CFG_PIN_MAX 17

typedef struct {
    char uplink[8];                      /* "wifi" (default) or "sim" */
    char wifi_ssid[NET_CFG_SSID_MAX];    /* falls back to CONFIG_RELAY_WIFI_SSID */
    char wifi_pass[NET_CFG_PASS_MAX];    /* falls back to CONFIG_RELAY_WIFI_PASS */
    char sim_apn[NET_CFG_APN_MAX];       /* default "v-internet" */
    char sim_pin[NET_CFG_PIN_MAX];       /* default "" */
} net_cfg_t;

extern net_cfg_t g_net_cfg;

/* Load from NVS (missing keys fall back to defaults). Call after nvs_flash_init(). */
void net_cfg_load(void);

/* Persist Wi-Fi credentials (also sets uplink = "wifi"). Returns 0 on success. */
int net_cfg_save_wifi(const char *ssid, const char *pass);

/* Persist SIM APN / PIN (uplink unchanged). pin may be NULL/"". Returns 0 on success. */
int net_cfg_save_sim(const char *apn, const char *pin);
