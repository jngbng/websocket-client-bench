add_executable(
  upbit_recorder
  ${CMAKE_CURRENT_LIST_DIR}/upbit_recorder.cpp
)

target_link_libraries(
  upbit_recorder
  PRIVATE
  argparse::argparse
  Boost::boost
  OpenSSL::SSL
  OpenSSL::Crypto
  certify::core
  common
)

target_include_directories(
  upbit_recorder
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)
