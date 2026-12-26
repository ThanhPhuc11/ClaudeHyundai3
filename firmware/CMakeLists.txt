cmake_minimum_required(VERSION 3.16)
project(relay_host C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
add_compile_options(-Wall -Wextra -Werror)

add_library(relay_core
    src/frame_codec.c
    src/http_session.c
    src/meta_json.c
    src/router.c
)
target_include_directories(relay_core PUBLIC src)

add_library(relay_mem host/mem_stream.c)
target_include_directories(relay_mem PUBLIC host src)
target_link_libraries(relay_mem PUBLIC relay_core)

function(host_test name)
    add_executable(${name} host/tests/${name}.c)
    target_link_libraries(${name} PRIVATE relay_mem)
    target_compile_definitions(${name} PRIVATE VECTORS_PATH="${CMAKE_SOURCE_DIR}/../contract/vectors.json")
    add_test(NAME ${name} COMMAND ${name})
endfunction()

host_test(test_frame)
host_test(test_http)
host_test(test_router)

add_executable(sim_main host/sim_main.c)
target_link_libraries(sim_main PRIVATE relay_core)
enable_testing()
