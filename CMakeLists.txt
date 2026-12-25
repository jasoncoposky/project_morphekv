cmake_minimum_required(VERSION 3.20)
project(project_morphekv VERSION 1.0.0 LANGUAGES C CXX)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(MORPHEKV_BUILD_TESTS "Build MorpheKV unit, parity, and benchmark targets" ON)
option(MORPHEKV_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(ZSTD REQUIRED IMPORTED_TARGET libzstd)
pkg_check_modules(ZMQ REQUIRED IMPORTED_TARGET libzmq)
include(FetchContent)

# 1. Project Morphe (Z3-verified Telos B-tree serialization library)
set(_default_morphe_dir "${CMAKE_CURRENT_SOURCE_DIR}/../project_morphe")
set(MORPHE_DIR "${_default_morphe_dir}" CACHE PATH "Path to project_morphe repository")
if(NOT TARGET morphe)
    if(EXISTS "${MORPHE_DIR}/CMakeLists.txt")
        set(MORPHE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
        set(MORPHE_DISABLE_OBSERVABILITY ON CACHE BOOL "" FORCE)
        add_subdirectory("${MORPHE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/project_morphe")
    else()
        message(FATAL_ERROR "project_morphe not found at '${MORPHE_DIR}'. Set -DMORPHE_DIR=<path>.")
    endif()
endif()

# 2. xxHash v0.8.2 (SIMD XXH3_64bits for Merkle tree & WAL checksums)
FetchContent_Declare(
    xxhash
    GIT_REPOSITORY https://github.com/Cyan4973/xxHash.git
    GIT_TAG        v0.8.2
    GIT_SHALLOW    TRUE
    SOURCE_SUBDIR  cmake_unofficial
)
set(XXHASH_BUILD_ALIASES ON CACHE BOOL "" FORCE)
set(XXHASH_BUILD_XXHSUM OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(xxhash)

# 3. Telos 1.0.0 Verified Core Workspace (morphekv_telos)
if(DEFINED ENV{TELOS_ROOT} AND NOT "$ENV{TELOS_ROOT}" STREQUAL "")
    set(_default_telos_root "$ENV{TELOS_ROOT}")
elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../project_telos/cmake/TelosMacros.cmake")
    set(_default_telos_root "${CMAKE_CURRENT_SOURCE_DIR}/../project_telos")
else()
    set(_default_telos_root "")
endif()
set(TELOS_ROOT "${_default_telos_root}" CACHE PATH "Optional path to project_telos repository")

if(NOT "${TELOS_ROOT}" STREQUAL "" AND EXISTS "${TELOS_ROOT}/cmake/TelosMacros.cmake")
    include("${TELOS_ROOT}/cmake/TelosMacros.cmake")
    telos_add_library(morphekv_telos
        WORKSPACE "${CMAKE_CURRENT_SOURCE_DIR}/telos"
        OPT O3
        LTO
    )
else()
    find_package(Telos REQUIRED HINTS "$ENV{HOME}/.local/lib/cmake/Telos" "/usr/local/lib/cmake/Telos")
    telos_add_workspace_library(morphekv_telos
        WORKSPACE "${CMAKE_CURRENT_SOURCE_DIR}/telos"
        OPT_LEVEL 3
    )
endif()

# 4. MorpheKV Engine Library (C++20 zero-copy ergonomic wrapper over Z3-verified Telos core)
add_library(morphekv_engine INTERFACE)
add_library(morphekv::engine ALIAS morphekv_engine)

target_include_directories(morphekv_engine INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${xxhash_SOURCE_DIR}>
)
target_link_libraries(morphekv_engine INTERFACE
    morphekv_telos
    morphe::morphe
    xxhash
    PkgConfig::ZSTD
    PkgConfig::ZMQ
    Threads::Threads
)

# Standalone MorpheKV ZMQ + Peer Mesh + CDC Server binary
add_executable(morphekv_server
    src/main.cpp
)
target_link_libraries(morphekv_server PRIVATE morphekv::engine)
if(NOT MSVC)
    target_compile_options(morphekv_server PRIVATE -O3 -Wall -Wextra)
endif()

# 5. Tests & Parity Benchmarks
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR AND MORPHEKV_BUILD_TESTS)
    enable_testing()

    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_Declare(
        gtest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG        v1.17.0
        GIT_SHALLOW    TRUE
    )
    FetchContent_MakeAvailable(gtest)

    add_executable(test_morphekv_wave1
        tests/test_wave1_primitives.cpp
    )
    target_link_libraries(test_morphekv_wave1 PRIVATE morphekv::engine gtest_main)
    if(NOT MSVC)
        target_compile_options(test_morphekv_wave1 PRIVATE -O3 -Wall -Wextra)
    endif()
    add_test(NAME test_morphekv_wave1 COMMAND test_morphekv_wave1)

    add_executable(test_morphekv_wave2
        tests/test_wave2_btree_wal.cpp
    )
    target_link_libraries(test_morphekv_wave2 PRIVATE morphekv::engine gtest_main)
    if(NOT MSVC)
        target_compile_options(test_morphekv_wave2 PRIVATE -O3 -Wall -Wextra)
    endif()
    add_test(NAME test_morphekv_wave2 COMMAND test_morphekv_wave2)

    add_executable(test_morphekv_wave3
        tests/test_wave3_store_sync.cpp
    )
    target_link_libraries(test_morphekv_wave3 PRIVATE morphekv::engine gtest_main)
    if(NOT MSVC)
        target_compile_options(test_morphekv_wave3 PRIVATE -O3 -Wall -Wextra)
    endif()
    add_test(NAME test_morphekv_wave3 COMMAND test_morphekv_wave3)

    add_executable(test_morphekv_wave4
        tests/test_wave4_network.cpp
    )
    target_link_libraries(test_morphekv_wave4 PRIVATE morphekv::engine gtest_main)
    if(NOT MSVC)
        target_compile_options(test_morphekv_wave4 PRIVATE -O3 -Wall -Wextra)
    endif()
    add_test(NAME test_morphekv_wave4 COMMAND test_morphekv_wave4)

    # Head-to-head parity benchmarks against legacy C++ L3KV when sibling checkout is present
    set(_l3kv_dir "${CMAKE_CURRENT_SOURCE_DIR}/../L3KV")
    if(EXISTS "${_l3kv_dir}/src/engine/clock.cpp")
        add_executable(bench_morphekv_wave1_parity
            benchmarks/bench_wave1_parity.cpp
            "${_l3kv_dir}/src/engine/clock.cpp"
        )
        target_include_directories(bench_morphekv_wave1_parity BEFORE PRIVATE
            "${CMAKE_CURRENT_SOURCE_DIR}/include"
        )
        target_include_directories(bench_morphekv_wave1_parity PRIVATE
            "${_l3kv_dir}/src"
            "${xxhash_SOURCE_DIR}"
        )
        target_link_libraries(bench_morphekv_wave1_parity PRIVATE morphekv::engine)
        if(NOT MSVC)
            target_compile_options(bench_morphekv_wave1_parity PRIVATE -O3 -march=native -Wall -Wextra)
        endif()

        add_executable(bench_morphekv_wave2_parity
            benchmarks/bench_wave2_parity.cpp
        )
        target_include_directories(bench_morphekv_wave2_parity BEFORE PRIVATE
            "${CMAKE_CURRENT_SOURCE_DIR}/include"
        )
        target_include_directories(bench_morphekv_wave2_parity PRIVATE
            "${_l3kv_dir}/src"
            "${xxhash_SOURCE_DIR}"
        )
        target_link_libraries(bench_morphekv_wave2_parity PRIVATE morphekv::engine)
        if(NOT MSVC)
            target_compile_options(bench_morphekv_wave2_parity PRIVATE -O3 -march=native -Wall -Wextra)
        endif()

        add_executable(bench_morphekv_wave3_parity
            benchmarks/bench_wave3_parity.cpp
        )
        target_link_libraries(bench_morphekv_wave3_parity PRIVATE morphekv::engine)
        if(NOT MSVC)
            target_compile_options(bench_morphekv_wave3_parity PRIVATE -O3 -march=native -Wall -Wextra)
        endif()

        add_executable(bench_morphekv_wave4_parity
            benchmarks/bench_wave4_parity.cpp
        )
        target_link_libraries(bench_morphekv_wave4_parity PRIVATE morphekv::engine)
        if(NOT MSVC)
            target_compile_options(bench_morphekv_wave4_parity PRIVATE -O3 -march=native -Wall -Wextra)
        endif()
    endif()
endif()
