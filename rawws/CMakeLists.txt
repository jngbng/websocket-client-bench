add_executable(
  rawws_client
  ${CMAKE_CURRENT_LIST_DIR}/rawws_client.cpp
)

target_link_libraries(
  rawws_client
  PRIVATE
  OpenSSL::SSL
  OpenSSL::Crypto
  common
)

target_include_directories(
  rawws_client
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)
