cmake_minimum_required(VERSION 3.16)
project(TaskScheduler CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ── Release build flags ───────────────────────────────────────────────────────
if(MSVC)
    add_compile_options(/O2 /W4 /EHsc)
else()
    add_compile_options(-O2 -Wall -Wextra -pthread)
    add_link_options(-pthread)
endif()

# ── Include paths ─────────────────────────────────────────────────────────────
include_directories(include)

# ── Executable ────────────────────────────────────────────────────────────────
add_executable(task_scheduler src/main.cpp)

if(NOT MSVC)
    target_link_libraries(task_scheduler pthread)
endif()

message(STATUS "Build type : ${CMAKE_BUILD_TYPE}")
message(STATUS "Compiler   : ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
