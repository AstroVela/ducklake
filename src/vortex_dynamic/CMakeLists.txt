find_package(TBB REQUIRED)
find_path(R7_ROCKSDB_INCLUDE_DIR rocksdb/db.h REQUIRED)
find_library(R7_ROCKSDB_LIBRARY rocksdb REQUIRED)
set(R7_ROCKSDB_LINK_LIBRARIES
    ""
    CACHE STRING
          "Codec libraries required when linking a static R7 RocksDB library")
find_path(R7_ZSTD_INCLUDE_DIR zstd.h REQUIRED)
find_package(
  Python
  COMPONENTS Interpreter
  REQUIRED)

set(overlays
    "${CMAKE_CURRENT_SOURCE_DIR}/../../test/vane/spfresh_update/native-update.patch"
    "${CMAKE_CURRENT_SOURCE_DIR}/dynamic-sdk.patch"
    "${CMAKE_CURRENT_SOURCE_DIR}/serial-lire-sdk.patch"
    "${CMAKE_CURRENT_SOURCE_DIR}/serial-lire-merge-sdk.patch")
set_property(
  DIRECTORY
  APPEND
  PROPERTY CMAKE_CONFIGURE_DEPENDS ${overlays}
           "${VORTEX_SPFRESH_NATIVE}/patch-sha256.txt"
           "${CMAKE_CURRENT_SOURCE_DIR}/prepare_sdk.py")
execute_process(
  COMMAND "${Python_EXECUTABLE}" -I "${CMAKE_CURRENT_SOURCE_DIR}/prepare_sdk.py"
          "${VORTEX_SPFRESH_NATIVE}" "${CMAKE_CURRENT_BINARY_DIR}" ${overlays}
  RESULT_VARIABLE result
  OUTPUT_VARIABLE r7_source
  OUTPUT_STRIP_TRAILING_WHITESPACE)
if(NOT result EQUAL 0)
  message(FATAL_ERROR "Cannot prepare the pinned R7 SPFresh source")
endif()

file(GLOB_RECURSE sources CONFIGURE_DEPENDS
     "${r7_source}/AnnService/src/Core/*.cpp"
     "${r7_source}/AnnService/src/Helper/*.cpp")
list(FILTER sources EXCLUDE REGEX "ExtraSPDKController\\.cpp$")
add_library(ducklake_vortex_dynamic STATIC spfresh.cpp ${sources})
# Keep the SDK's zstd headers separate from DuckDB's namespaced zstd headers.
set_property(TARGET ducklake_vortex_dynamic PROPERTY INCLUDE_DIRECTORIES "")
set_target_properties(
  ducklake_vortex_dynamic
  PROPERTIES CXX_STANDARD 17
             CXX_STANDARD_REQUIRED ON
             POSITION_INDEPENDENT_CODE ON
             CXX_VISIBILITY_PRESET hidden
             VISIBILITY_INLINES_HIDDEN ON)
# The Rust static provider has its own differently configured SPTAG types.
target_compile_definitions(
  ducklake_vortex_dynamic PRIVATE SPTAG=DuckLakeDynamicSPTAG ROCKSDB
                                  SPTAG_ROCKSDB_ONLY SPTAG_DISABLE_NUMA)
# The SDK declares cpuid outside its SPTAG namespace.
set_source_files_properties(
  "${r7_source}/AnnService/src/Core/Common/InstructionUtils.cpp"
  PROPERTIES COMPILE_DEFINITIONS "cpuid=ducklake_dynamic_cpuid")
target_include_directories(
  ducklake_vortex_dynamic
  PRIVATE "${r7_source}/AnnService" "${CMAKE_CURRENT_SOURCE_DIR}"
          "${R7_ROCKSDB_INCLUDE_DIR}" "${R7_ZSTD_INCLUDE_DIR}")
target_link_libraries(
  ducklake_vortex_dynamic
  PRIVATE OpenMP::OpenMP_CXX TBB::tbb "${R7_ROCKSDB_LIBRARY}"
          ${R7_ROCKSDB_LINK_LIBRARIES} "${DUCKLAKE_SPFRESH_ZSTD}")
