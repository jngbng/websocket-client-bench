# The wss clients once more, linked against BoringSSL instead of OpenSSL.
#
# BoringSSL has the same API and the same symbol names as OpenSSL, so a program
# can only contain one of the two. push_server always uses OpenSSL.

# Built like OpenSSL from Conan: -O3, no LTO, assembly enabled.
CPMAddPackage(
  NAME boringssl
  GITHUB_REPOSITORY google/boringssl
  GIT_TAG 0.20261208.0
  GIT_SHALLOW TRUE
  EXCLUDE_FROM_ALL YES
  SYSTEM YES
  OPTIONS "BUILD_TESTING OFF" "CMAKE_INTERPROCEDURAL_OPTIMIZATION OFF"
)

function(add_boringssl_client name source)
  add_executable(${name} ${PROJECT_SOURCE_DIR}/${source})
  target_link_libraries(${name} PRIVATE ssl crypto common ${ARGN})
  target_include_directories(${name} PRIVATE ${PROJECT_SOURCE_DIR})
  set_target_properties(${name} PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${PROJECT_BINARY_DIR}/boringssl)
endfunction()

add_boringssl_client(rawws_boring_client rawws/rawws_client.cpp)
add_boringssl_client(beast_boring_client boost_beast/beast_client.cpp Boost::boost)
add_boringssl_client(beast_tuned_boring_client boost_beast/beast_tuned_client.cpp Boost::boost)
target_compile_definitions(beast_tuned_boring_client PRIVATE BEAST_READ_AHEAD)
# wspp does not build: it uses BIO_new_ssl_connect(), which BoringSSL dropped.
