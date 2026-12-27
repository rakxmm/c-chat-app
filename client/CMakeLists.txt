project(client C)

cmake_minimum_required(VERSION 3.10)

add_executable(client client.c)

target_link_libraries(client PRIVATE pthread)