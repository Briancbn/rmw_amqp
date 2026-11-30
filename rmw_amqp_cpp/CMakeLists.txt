cmake_minimum_required(VERSION 3.8)
project(rmw_amqp_cpp)

if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  add_compile_options(-Wall -Wextra -Wpedantic)
endif()

find_package(ament_cmake REQUIRED)
find_package(amqp_client REQUIRED)
find_package(rcutils REQUIRED)
find_package(rmw REQUIRED)
find_package(rosidl_runtime_c REQUIRED)
find_package(rosidl_typesupport_fastrtps_c REQUIRED)
find_package(rosidl_typesupport_fastrtps_cpp REQUIRED)
find_package(fastcdr REQUIRED CONFIG)

add_library(${PROJECT_NAME} SHARED
  src/rmw_amqp.cpp
)

target_include_directories(${PROJECT_NAME} PRIVATE
  src
)

target_link_libraries(${PROJECT_NAME}
  amqp_client::amqp_client
  fastcdr
)

ament_target_dependencies(${PROJECT_NAME}
  rcutils
  rmw
  rosidl_runtime_c
  rosidl_typesupport_fastrtps_c
  rosidl_typesupport_fastrtps_cpp
)

# Register as an RMW implementation
register_rmw_implementation(
  "c:rosidl_typesupport_c"
  "cpp:rosidl_typesupport_cpp"
)

ament_export_libraries(${PROJECT_NAME})
ament_export_dependencies(
  amqp_client
  rcutils
  rmw
  rosidl_runtime_c
  rosidl_typesupport_fastrtps_c
  rosidl_typesupport_fastrtps_cpp
)

install(TARGETS ${PROJECT_NAME}
  ARCHIVE DESTINATION lib
  LIBRARY DESTINATION lib
  RUNTIME DESTINATION bin
)

if(BUILD_TESTING)
  find_package(ament_lint_auto REQUIRED)
  ament_lint_auto_find_test_dependencies()
endif()

ament_package()
