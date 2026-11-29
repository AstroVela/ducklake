add_library(
  ducklake_functions OBJECT
  base_metadata_function.cpp
  ducklake_add_data_files.cpp
  ducklake_commit.cpp
  ducklake_cleanup_files.cpp
  ducklake_expire_snapshots.cpp
  ducklake_flush_inlined_data.cpp
  ducklake_current_snapshot.cpp
  ducklake_last_committed_snapshot.cpp
  ducklake_list_files.cpp
  ducklake_compaction_functions.cpp
  ducklake_set_commit_message.cpp
  ducklake_set_option.cpp
  ducklake_snapshots.cpp
  ducklake_options.cpp
  ducklake_settings.cpp
  ducklake_table_changes.cpp
  ducklake_table_info.cpp
  ducklake_table_insertions.cpp
  ducklake_murmur3.cpp)
if(DUCKLAKE_ENABLE_VORTEX)
  target_sources(
    ducklake_functions
    PRIVATE ducklake_vortex_view_function.cpp
            ducklake_vortex_index_function.cpp
            ducklake_vortex_search_function.cpp
            ducklake_vortex_optimizer_function.cpp
            ducklake_vortex_write_function.cpp)
endif()
if(DUCKLAKE_ENABLE_VORTEX_DYNAMIC)
  target_sources(ducklake_functions
                 PRIVATE ducklake_vortex_dynamic_function.cpp)
endif()

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:ducklake_functions>
    PARENT_SCOPE)
