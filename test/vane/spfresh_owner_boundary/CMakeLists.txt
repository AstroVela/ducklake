cmake_minimum_required(VERSION 3.20)
project(spfresh_owner_boundary_probe LANGUAGES CXX)

add_subdirectory("${VORTEX_SOURCE}/vortex-index-spfresh/native" native)
target_sources(vortex_spfresh_pic_check PRIVATE probe.cpp)
target_compile_definitions(vortex_spfresh_pic_check PRIVATE VORTEX_SPFRESH_TESTING VORTEX_SPFRESH_BENCHMARK)
target_include_directories(vortex_spfresh_pic_check PRIVATE "${VORTEX_SOURCE}/vortex-index-spfresh/native")
