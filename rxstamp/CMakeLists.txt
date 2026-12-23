# LD_PRELOAD=build/rxstamp/librxstamp.so: kernel receive time of every socket read (see rxstamp.cpp).
add_library(rxstamp SHARED ${CMAKE_CURRENT_LIST_DIR}/rxstamp.cpp)
set_target_properties(rxstamp PROPERTIES CXX_VISIBILITY_PRESET hidden INTERPROCEDURAL_OPTIMIZATION OFF)
target_link_libraries(rxstamp PRIVATE ${CMAKE_DL_LIBS})
