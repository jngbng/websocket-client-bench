find_package(hdr_histogram REQUIRED)

# Conan names the target after the linkage it built.
if(TARGET hdr_histogram::hdr_histogram_static)
  set(HDR_HISTOGRAM_TARGET hdr_histogram::hdr_histogram_static)
else()
  set(HDR_HISTOGRAM_TARGET hdr_histogram::hdr_histogram)
endif()

add_library(
  common
  ${CMAKE_CURRENT_LIST_DIR}/cmd.cpp
  ${CMAKE_CURRENT_LIST_DIR}/latency.cpp
)

target_link_libraries(
  common
  PRIVATE
  argparse::argparse
  ${HDR_HISTOGRAM_TARGET}
)

target_include_directories(
  common
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)
