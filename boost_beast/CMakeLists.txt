add_executable(
  beast_client
  ${CMAKE_CURRENT_LIST_DIR}/beast_client.cpp
)

target_link_libraries(
  beast_client
  PRIVATE
  Boost::boost
  OpenSSL::SSL
  OpenSSL::Crypto
  certify::core
  common
)

target_include_directories(
  beast_client
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)

add_executable(
  beast_coro_client
  ${CMAKE_CURRENT_LIST_DIR}/beast_coro_client.cpp
)

target_link_libraries(
  beast_coro_client
  PRIVATE
  Boost::boost
  OpenSSL::SSL
  OpenSSL::Crypto
  certify::core
  common
)

target_include_directories(
  beast_coro_client
  PUBLIC
  ${PROJECT_SOURCE_DIR}
)

# The same source with and without read_ahead_stream.
foreach(name beast_exec_client beast_tuned_client)
  add_executable(${name} ${CMAKE_CURRENT_LIST_DIR}/beast_tuned_client.cpp)
  target_link_libraries(
    ${name}
    PRIVATE
    Boost::boost
    OpenSSL::SSL
    OpenSSL::Crypto
    common
  )
  target_include_directories(${name} PUBLIC ${PROJECT_SOURCE_DIR})
endforeach()
target_compile_definitions(beast_tuned_client PRIVATE BEAST_READ_AHEAD)
