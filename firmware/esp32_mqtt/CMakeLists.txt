cmake_minimum_required(VERSION 3.16)

# TEST2 firmware: Wi-Fi STA + MQTT (EMQX) <-> TinyUSB CDC. Separate from firmware/esp32 (TEST1).
set(SDKCONFIG_DEFAULTS "sdkconfig.defaults")
if(EXISTS "${CMAKE_CURRENT_LIST_DIR}/sdkconfig.local")
    list(APPEND SDKCONFIG_DEFAULTS "sdkconfig.local")
endif()

include($ENV{IDF_PATH}/tools/cmake/project.cmake)
project(relay_mqtt)
