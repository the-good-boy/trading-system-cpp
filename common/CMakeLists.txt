
cmake_minimum_required(VERSION 3.16)

project(Common LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_compile_options(
    -Wall
    -Wextra
    -Werror
    -Wpedantic
)

find_package(Threads REQUIRED)

add_executable(lf_queue_example lf_queue_example.cpp)

target_include_directories(lf_queue_example PRIVATE
    ${PROJECT_SOURCE_DIR}
)

target_link_libraries(lf_queue_example PRIVATE Threads::Threads)
add_executable(logging_example logging_example.cpp)
target_link_libraries(logging_example PRIVATE Threads::Threads)

add_executable(socket_example
    socket_example.cpp
    tcp_server.cpp
    tcp_socket.cpp
)
target_link_libraries(socket_example PRIVATE Threads::Threads)


