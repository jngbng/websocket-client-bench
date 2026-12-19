add_executable(push_server ${CMAKE_CURRENT_LIST_DIR}/push_server.cpp)

target_link_libraries(
  push_server
  PRIVATE
  argparse::argparse
  OpenSSL::SSL
  OpenSSL::Crypto
  common
)

target_include_directories(
  push_server
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)
