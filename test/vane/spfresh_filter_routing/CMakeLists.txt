cmake_minimum_required(VERSION 3.20)
project(spfresh_filter_routing_replay LANGUAGES CXX)

add_subdirectory("${VORTEX_SOURCE}/vortex-index-spfresh/native" native)
target_sources(vortex_spfresh_pic_check PRIVATE replay.cpp)
target_include_directories(vortex_spfresh_pic_check PRIVATE "${VORTEX_SOURCE}/vortex-index-spfresh/native")
