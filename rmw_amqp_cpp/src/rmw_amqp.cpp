// Copyright 2026 Chen Bainian
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

#include "fastcdr/FastBuffer.h"
#include "fastcdr/Cdr.h"
#include "fastcdr/exceptions/NotEnoughMemoryException.h"

#include "rcutils/logging_macros.h"
#include "rcutils/strdup.h"
#include "rcutils/types/string_array.h"

#include "rmw/allocators.h"
#include "rmw/error_handling.h"
#include "rmw/features.h"
#include "rmw/get_network_flow_endpoints.h"
#include "rmw/get_node_info_and_types.h"
#include "rmw/get_service_names_and_types.h"
#include "rmw/get_topic_endpoint_info.h"
#include "rmw/get_topic_names_and_types.h"
#include "rmw/names_and_types.h"
#include "rmw/qos_profiles.h"
#include "rmw/rmw.h"
#include "rmw/topic_endpoint_info_array.h"
#include "rmw/validate_full_topic_name.h"

#include "rosidl_typesupport_fastrtps_c/identifier.h"
#include "rosidl_typesupport_fastrtps_cpp/identifier.hpp"
#include "rosidl_typesupport_fastrtps_cpp/message_type_support.h"


#include "amqp_client/transport.hpp"
#include "amqp_client/connection.hpp"
#include "amqp_client/connection_info.hpp"
#include "amqp_client/channel.hpp"
#include "amqp_client/amqp_error.hpp"
#include "amqp_client/envelope.hpp"

// ---------------------------------------------------------------------------
// Implementation identifier
// ---------------------------------------------------------------------------

static const char * const RMW_AMQP_ID = "rmw_amqp_cpp";
static const char * const AMQP_EXCHANGE = "ros2";
static const char * const CDR_FORMAT = "cdr";

// ---------------------------------------------------------------------------
// Helpers: routing key ↔ ROS topic name
//
// ROS topic "/chatter"      → AMQP routing key "rt.chatter"
// ROS topic "/foo/bar"      → AMQP routing key "rt.foo.bar"
// ---------------------------------------------------------------------------

static std::string topic_to_routing_key(const char * topic_name)
{
  // Strip leading slash, replace remaining slashes with dots, prepend "rt."
  std::string key = "rt.";
  const char * p = topic_name;
  if (*p == '/') {
    ++p;
  }
  while (*p != '\0') {
    key += (*p == '/') ? '.' : *p;
    ++p;
  }
  return key;
}

// ---------------------------------------------------------------------------
// ConnectionInfo from environment (with defaults)
// ---------------------------------------------------------------------------

static std::shared_ptr<amqp_client::ConnectionInfo> connection_info_from_env()
{
  auto info = std::make_shared<amqp_client::ConnectionInfo>();
  const char * host = std::getenv("RMW_AMQP_HOST");
  const char * port_str = std::getenv("RMW_AMQP_PORT");
  const char * vhost = std::getenv("RMW_AMQP_VHOST");
  const char * user = std::getenv("RMW_AMQP_USER");
  const char * pass = std::getenv("RMW_AMQP_PASSWORD");
  info->host(host ? host : "localhost");
  info->port(port_str ? std::stoi(port_str) : 5672);
  info->vhost(vhost ? vhost : "/");
  info->username(user ? user : "guest");
  info->password(pass ? pass : "guest");
  return info;
}

// ---------------------------------------------------------------------------
// Serialization: CDR via fastcdr
// ---------------------------------------------------------------------------

static bool serialize_message(
  const void * ros_message,
  const rosidl_message_type_support_t * type_support,
  std::vector<uint8_t> & buffer)
{
  const rosidl_message_type_support_t * ts =
    get_message_typesupport_handle(
    type_support,
    rosidl_typesupport_fastrtps_cpp::typesupport_identifier);
  if (ts == nullptr) {
    rcutils_reset_error();
    ts = get_message_typesupport_handle(
      type_support,
      rosidl_typesupport_fastrtps_c__identifier);
  }
  if (ts == nullptr) {
    RMW_SET_ERROR_MSG("failed to get fastrtps typesupport handle");
    return false;
  }
  const auto * cb =
    static_cast<const message_type_support_callbacks_t *>(ts->data);

  // get_serialized_size assumes offset 0; the CDR encapsulation header shifts us by 4 bytes,
  // potentially adding extra per-field alignment padding.  Double the computed size + 32 bytes
  // to cover any CDR alignment overhead.
  size_t capacity = static_cast<size_t>(cb->get_serialized_size(ros_message)) * 2u + 32u;

  std::vector<char> raw(capacity);
  eprosima::fastcdr::FastBuffer fast_buf(raw.data(), capacity);
  eprosima::fastcdr::Cdr cdr(
    fast_buf,
    eprosima::fastcdr::Cdr::DEFAULT_ENDIAN,
    eprosima::fastcdr::Cdr::DDS_CDR);

  try {
    cdr.serialize_encapsulation();
    if (!cb->cdr_serialize(ros_message, cdr)) {
      RMW_SET_ERROR_MSG("cdr_serialize failed");
      return false;
    }
  } catch (const eprosima::fastcdr::exception::NotEnoughMemoryException & e) {
    RMW_SET_ERROR_MSG(e.what());
    return false;
  }

  size_t len = cdr.getSerializedDataLength();
  buffer.assign(
    reinterpret_cast<const uint8_t *>(raw.data()),
    reinterpret_cast<const uint8_t *>(raw.data()) + len);
  return true;
}

static bool deserialize_message(
  const std::vector<uint8_t> & buffer,
  const rosidl_message_type_support_t * type_support,
  void * ros_message)
{
  const rosidl_message_type_support_t * ts =
    get_message_typesupport_handle(
    type_support,
    rosidl_typesupport_fastrtps_cpp::typesupport_identifier);
  if (ts == nullptr) {
    rcutils_reset_error();
    ts = get_message_typesupport_handle(
      type_support,
      rosidl_typesupport_fastrtps_c__identifier);
  }
  if (ts == nullptr) {
    RMW_SET_ERROR_MSG("failed to get fastrtps typesupport handle for deserialization");
    return false;
  }
  const auto * cb =
    static_cast<const message_type_support_callbacks_t *>(ts->data);

  eprosima::fastcdr::FastBuffer fast_buf(
    reinterpret_cast<char *>(const_cast<uint8_t *>(buffer.data())),
    buffer.size());
  eprosima::fastcdr::Cdr cdr(
    fast_buf,
    eprosima::fastcdr::Cdr::DEFAULT_ENDIAN,
    eprosima::fastcdr::Cdr::DDS_CDR);

  try {
    cdr.read_encapsulation();
    return cb->cdr_deserialize(cdr, ros_message);
  } catch (const eprosima::fastcdr::exception::NotEnoughMemoryException & e) {
    RMW_SET_ERROR_MSG(e.what());
    return false;
  }
}

// ---------------------------------------------------------------------------
// Open (or re-declare) the shared topic exchange on a channel
// ---------------------------------------------------------------------------

static bool declare_exchange(amqp_client::Channel * ch)
{
  amqp_client::AMQPError err;
  ch->exchange_declare(AMQP_EXCHANGE, "topic", false, true, false, false, &err);
  return !err;
}

// ---------------------------------------------------------------------------
// Internal data structures
// ---------------------------------------------------------------------------

struct rmw_context_impl_s
{
  std::shared_ptr<amqp_client::Transport> transport;
  std::shared_ptr<amqp_client::ConnectionInfo> connection_info;
};

struct NodeData
{
  std::string name;
  std::string ns;
};

struct GuardConditionData
{
  std::atomic<bool> triggered{false};
};

struct WaitSetData
{
  // placeholder; we do polling in rmw_wait
};

struct ServiceData
{
  // no-op stub so parameter services don't crash the node
};

struct ClientData
{
  // no-op stub
};

struct PublisherData
{
  std::shared_ptr<amqp_client::Connection> connection;
  std::shared_ptr<amqp_client::Channel> channel;
  std::string routing_key;
  const rosidl_message_type_support_t * type_support = nullptr;
};

struct SubscriptionData
{
  std::shared_ptr<amqp_client::Connection> connection;
  std::shared_ptr<amqp_client::Channel> channel;
  std::string queue_name;
  const rosidl_message_type_support_t * type_support = nullptr;

  // thread-safe incoming message queue
  std::queue<std::vector<uint8_t>> msg_queue;
  std::mutex queue_mutex;

  std::thread consume_thread;
  std::atomic<bool> running{true};
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

#define CHECK_IMPL_ID(entity, ret) \
  do { \
    if (!entity || entity->implementation_identifier != RMW_AMQP_ID) { \
      RMW_SET_ERROR_MSG("wrong implementation identifier"); \
      return ret; \
    } \
  } while (0)

static std::shared_ptr<amqp_client::Connection> open_connection(
  rmw_context_t * ctx)
{
  auto * impl = ctx->impl;
  amqp_client::AMQPError err;
  auto conn = impl->transport->create_connection(impl->connection_info, &err);
  if (!conn) {
    RMW_SET_ERROR_MSG("failed to create AMQP connection");
    return nullptr;
  }
  return conn;
}

// ---------------------------------------------------------------------------
// rmw API
// ---------------------------------------------------------------------------

extern "C"
{

const char *
rmw_get_implementation_identifier()
{
  return RMW_AMQP_ID;
}

const char *
rmw_get_serialization_format()
{
  return CDR_FORMAT;
}

// --- init options -----------------------------------------------------------

rmw_ret_t
rmw_init_options_init(rmw_init_options_t * init_options, rcutils_allocator_t allocator)
{
  if (!init_options) {
    RMW_SET_ERROR_MSG("init_options is null");
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (init_options->implementation_identifier) {
    RMW_SET_ERROR_MSG("already initialized");
    return RMW_RET_INVALID_ARGUMENT;
  }
  *init_options = rmw_get_zero_initialized_init_options();
  init_options->instance_id = 0;
  init_options->implementation_identifier = RMW_AMQP_ID;
  init_options->domain_id = RMW_DEFAULT_DOMAIN_ID;
  init_options->security_options = rmw_get_default_security_options();
  init_options->localhost_only = RMW_LOCALHOST_ONLY_DEFAULT;
  init_options->enclave = nullptr;
  init_options->allocator = allocator;
  init_options->impl = nullptr;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_init_options_copy(const rmw_init_options_t * src, rmw_init_options_t * dst)
{
  if (!src || !dst) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (src->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INCORRECT_RMW_IMPLEMENTATION;
  }
  if (dst->implementation_identifier) {
    RMW_SET_ERROR_MSG("dst already initialized");
    return RMW_RET_INVALID_ARGUMENT;
  }
  *dst = *src;
  if (src->enclave) {
    dst->enclave = rcutils_strdup(src->enclave, src->allocator);
    if (!dst->enclave) {
      return RMW_RET_BAD_ALLOC;
    }
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_init_options_fini(rmw_init_options_t * init_options)
{
  if (!init_options) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (init_options->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INCORRECT_RMW_IMPLEMENTATION;
  }
  if (init_options->enclave) {
    init_options->allocator.deallocate(
      init_options->enclave, init_options->allocator.state);
    init_options->enclave = nullptr;
  }
  *init_options = rmw_get_zero_initialized_init_options();
  return RMW_RET_OK;
}

// --- context ----------------------------------------------------------------

rmw_ret_t
rmw_init(const rmw_init_options_t * options, rmw_context_t * context)
{
  if (!options || !context) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (options->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INCORRECT_RMW_IMPLEMENTATION;
  }
  if (context->impl) {
    RMW_SET_ERROR_MSG("context already initialized");
    return RMW_RET_INVALID_ARGUMENT;
  }

  context->instance_id = options->instance_id;
  context->implementation_identifier = RMW_AMQP_ID;
  context->actual_domain_id = options->domain_id;

  auto * impl = new rmw_context_impl_t();
  impl->transport = amqp_client::Transport::create_default();
  impl->connection_info = connection_info_from_env();
  context->impl = impl;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_shutdown(rmw_context_t * context)
{
  if (!context || context->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_context_fini(rmw_context_t * context)
{
  if (!context || context->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  delete context->impl;
  context->impl = nullptr;
  *context = rmw_get_zero_initialized_context();
  return RMW_RET_OK;
}

// --- guard condition --------------------------------------------------------

rmw_guard_condition_t *
rmw_create_guard_condition(rmw_context_t * context)
{
  if (!context || context->implementation_identifier != RMW_AMQP_ID) {
    RMW_SET_ERROR_MSG("invalid context");
    return nullptr;
  }
  auto * gc = rmw_guard_condition_allocate();
  if (!gc) {
    return nullptr;
  }
  gc->implementation_identifier = RMW_AMQP_ID;
  gc->context = context;
  gc->data = new GuardConditionData();
  return gc;
}

rmw_ret_t
rmw_destroy_guard_condition(rmw_guard_condition_t * guard_condition)
{
  CHECK_IMPL_ID(guard_condition, RMW_RET_INVALID_ARGUMENT);
  delete static_cast<GuardConditionData *>(guard_condition->data);
  rmw_guard_condition_free(guard_condition);
  return RMW_RET_OK;
}

rmw_ret_t
rmw_trigger_guard_condition(const rmw_guard_condition_t * guard_condition)
{
  CHECK_IMPL_ID(guard_condition, RMW_RET_INVALID_ARGUMENT);
  static_cast<GuardConditionData *>(guard_condition->data)->triggered.store(true);
  return RMW_RET_OK;
}

// --- node -------------------------------------------------------------------

rmw_node_t *
rmw_create_node(
  rmw_context_t * context,
  const char * name,
  const char * namespace_)
{
  if (!context || context->implementation_identifier != RMW_AMQP_ID) {
    RMW_SET_ERROR_MSG("invalid context");
    return nullptr;
  }
  if (!name || !namespace_) {
    RMW_SET_ERROR_MSG("null node name or namespace");
    return nullptr;
  }

  auto * node = rmw_node_allocate();
  if (!node) {
    return nullptr;
  }

  auto * gc = rmw_create_guard_condition(context);
  if (!gc) {
    rmw_node_free(node);
    return nullptr;
  }

  auto * nd = new NodeData();
  nd->name = name;
  nd->ns = namespace_;

  node->implementation_identifier = RMW_AMQP_ID;
  node->name = rcutils_strdup(name, rcutils_get_default_allocator());
  node->namespace_ = rcutils_strdup(namespace_, rcutils_get_default_allocator());
  node->context = context;
  // Store gc pointer in data; we wrap it in a struct
  node->data = gc;
  return node;
}

rmw_ret_t
rmw_destroy_node(rmw_node_t * node)
{
  CHECK_IMPL_ID(node, RMW_RET_INVALID_ARGUMENT);
  auto * gc = static_cast<rmw_guard_condition_t *>(node->data);
  rmw_ret_t gc_ret = rmw_destroy_guard_condition(gc);
  (void)gc_ret;
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(node->name), rcutils_get_default_allocator().state);
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(node->namespace_), rcutils_get_default_allocator().state);
  rmw_node_free(node);
  return RMW_RET_OK;
}

const rmw_guard_condition_t *
rmw_node_get_graph_guard_condition(const rmw_node_t * node)
{
  if (!node || node->implementation_identifier != RMW_AMQP_ID) {
    return nullptr;
  }
  return static_cast<const rmw_guard_condition_t *>(node->data);
}

// --- publisher --------------------------------------------------------------

rmw_ret_t
rmw_init_publisher_allocation(
  const rosidl_message_type_support_t *,
  const rosidl_runtime_c__Sequence__bound *,
  rmw_publisher_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_fini_publisher_allocation(rmw_publisher_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_publisher_t *
rmw_create_publisher(
  const rmw_node_t * node,
  const rosidl_message_type_support_t * type_support,
  const char * topic_name,
  const rmw_qos_profile_t * /* qos_profile */,
  const rmw_publisher_options_t * publisher_options)
{
  CHECK_IMPL_ID(node, nullptr);
  if (!type_support || !topic_name || !publisher_options) {
    RMW_SET_ERROR_MSG("null argument");
    return nullptr;
  }

  auto conn = open_connection(node->context);
  if (!conn) {
    return nullptr;
  }

  amqp_client::AMQPError err;
  auto ch = conn->channel(nullptr, &err);
  if (!ch) {
    RMW_SET_ERROR_MSG("failed to open AMQP channel for publisher");
    return nullptr;
  }

  if (!declare_exchange(ch.get())) {
    RMW_SET_ERROR_MSG("failed to declare exchange");
    return nullptr;
  }

  auto * pd = new PublisherData();
  pd->connection = conn;
  pd->channel = ch;
  pd->routing_key = topic_to_routing_key(topic_name);
  pd->type_support = type_support;

  auto * pub = rmw_publisher_allocate();
  if (!pub) {
    delete pd;
    return nullptr;
  }
  pub->implementation_identifier = RMW_AMQP_ID;
  pub->data = pd;
  pub->topic_name = rcutils_strdup(topic_name, rcutils_get_default_allocator());
  pub->options = *publisher_options;
  pub->can_loan_messages = false;
  return pub;
}

rmw_ret_t
rmw_destroy_publisher(rmw_node_t * node, rmw_publisher_t * publisher)
{
  CHECK_IMPL_ID(node, RMW_RET_INVALID_ARGUMENT);
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  auto * pd = static_cast<PublisherData *>(publisher->data);
  delete pd;
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(publisher->topic_name), rcutils_get_default_allocator().state);
  rmw_publisher_free(publisher);
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publish(
  const rmw_publisher_t * publisher,
  const void * ros_message,
  rmw_publisher_allocation_t * /* allocation */)
{
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  if (!ros_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  auto * pd = static_cast<PublisherData *>(publisher->data);

  std::vector<uint8_t> buf;
  if (!serialize_message(ros_message, pd->type_support, buf)) {
    return RMW_RET_ERROR;
  }

  amqp_client::AMQPError err;
  std::string body(reinterpret_cast<const char *>(buf.data()), buf.size());
  pd->channel->basic_publish(
    AMQP_EXCHANGE, pd->routing_key, body, false, false, &err);
  if (err) {
    RMW_SET_ERROR_MSG(err.str().c_str());
    return RMW_RET_ERROR;
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publish_serialized_message(
  const rmw_publisher_t * publisher,
  const rmw_serialized_message_t * serialized_message,
  rmw_publisher_allocation_t * /* allocation */)
{
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  if (!serialized_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  auto * pd = static_cast<PublisherData *>(publisher->data);
  amqp_client::AMQPError err;
  std::string body(
    reinterpret_cast<const char *>(serialized_message->buffer),
    serialized_message->buffer_length);
  pd->channel->basic_publish(
    AMQP_EXCHANGE, pd->routing_key, body, false, false, &err);
  if (err) {
    RMW_SET_ERROR_MSG(err.str().c_str());
    return RMW_RET_ERROR;
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publisher_count_matched_subscriptions(const rmw_publisher_t * publisher, size_t * count)
{
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  if (!count) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *count = 0;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publisher_get_actual_qos(const rmw_publisher_t * publisher, rmw_qos_profile_t * qos)
{
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  if (!qos) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *qos = rmw_qos_profile_default;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publisher_assert_liveliness(const rmw_publisher_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_publisher_wait_for_all_acked(const rmw_publisher_t *, rmw_time_t)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_borrow_loaned_message(const rmw_publisher_t *, const rosidl_message_type_support_t *, void **)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_return_loaned_message_from_publisher(const rmw_publisher_t *, void *)
{
  return RMW_RET_UNSUPPORTED;
}

// --- serialization ----------------------------------------------------------

rmw_ret_t
rmw_serialize(
  const void * ros_message,
  const rosidl_message_type_support_t * type_support,
  rmw_serialized_message_t * serialized_message)
{
  if (!ros_message || !type_support || !serialized_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::vector<uint8_t> buf;
  if (!serialize_message(ros_message, type_support, buf)) {
    return RMW_RET_ERROR;
  }
  if (serialized_message->buffer_capacity < buf.size()) {
    if (rmw_serialized_message_resize(serialized_message, buf.size()) != RMW_RET_OK) {
      return RMW_RET_BAD_ALLOC;
    }
  }
  std::memcpy(serialized_message->buffer, buf.data(), buf.size());
  serialized_message->buffer_length = buf.size();
  return RMW_RET_OK;
}

rmw_ret_t
rmw_deserialize(
  const rmw_serialized_message_t * serialized_message,
  const rosidl_message_type_support_t * type_support,
  void * ros_message)
{
  if (!serialized_message || !type_support || !ros_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::vector<uint8_t> buf(
    serialized_message->buffer,
    serialized_message->buffer + serialized_message->buffer_length);
  return deserialize_message(buf, type_support, ros_message) ?
    RMW_RET_OK : RMW_RET_ERROR;
}

rmw_ret_t
rmw_get_serialized_message_size(
  const rosidl_message_type_support_t *,
  const rosidl_runtime_c__Sequence__bound *,
  size_t *)
{
  return RMW_RET_UNSUPPORTED;
}

// --- subscription -----------------------------------------------------------

rmw_ret_t
rmw_init_subscription_allocation(
  const rosidl_message_type_support_t *,
  const rosidl_runtime_c__Sequence__bound *,
  rmw_subscription_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_fini_subscription_allocation(rmw_subscription_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_subscription_t *
rmw_create_subscription(
  const rmw_node_t * node,
  const rosidl_message_type_support_t * type_support,
  const char * topic_name,
  const rmw_qos_profile_t * /* qos_policies */,
  const rmw_subscription_options_t * subscription_options)
{
  CHECK_IMPL_ID(node, nullptr);
  if (!type_support || !topic_name || !subscription_options) {
    RMW_SET_ERROR_MSG("null argument");
    return nullptr;
  }

  auto conn = open_connection(node->context);
  if (!conn) {
    return nullptr;
  }

  amqp_client::AMQPError err;
  auto ch = conn->channel(nullptr, &err);
  if (!ch) {
    RMW_SET_ERROR_MSG("failed to open AMQP channel for subscription");
    return nullptr;
  }

  if (!declare_exchange(ch.get())) {
    RMW_SET_ERROR_MSG("failed to declare exchange");
    return nullptr;
  }

  std::string routing_key = topic_to_routing_key(topic_name);

  // exclusive, auto-delete anonymous queue
  std::string queue = ch->queue_declare("", false, false, true, true, &err);
  if (err || queue.empty()) {
    RMW_SET_ERROR_MSG("queue_declare failed");
    return nullptr;
  }

  ch->queue_bind(queue, AMQP_EXCHANGE, routing_key, &err);
  if (err) {
    RMW_SET_ERROR_MSG("queue_bind failed");
    return nullptr;
  }

  auto * sd = new SubscriptionData();
  sd->connection = conn;
  sd->channel = ch;
  sd->queue_name = queue;
  sd->type_support = type_support;

  // set up the message callback before starting the consume thread
  amqp_client::Channel::MessageCallback on_msg =
    [sd](const amqp_client::Envelope & env) {
      std::vector<uint8_t> bytes(env.message.body.begin(), env.message.body.end());
      {
        std::lock_guard<std::mutex> lock(sd->queue_mutex);
        sd->msg_queue.push(std::move(bytes));
      }
    };

  std::string consumer_tag =
    ch->basic_consume(queue, on_msg, false, true, false, "", &err);
  if (err) {
    RMW_SET_ERROR_MSG("basic_consume failed");
    delete sd;
    return nullptr;
  }
  (void)consumer_tag;

  sd->consume_thread = std::thread(
    [sd]() {
      while (sd->running.load()) {
        sd->channel->start_consuming(0.01);  // 10 ms poll
      }
    });

  auto * sub = rmw_subscription_allocate();
  if (!sub) {
    sd->running.store(false);
    sd->consume_thread.join();
    delete sd;
    return nullptr;
  }
  sub->implementation_identifier = RMW_AMQP_ID;
  sub->data = sd;
  sub->topic_name = rcutils_strdup(topic_name, rcutils_get_default_allocator());
  sub->options = *subscription_options;
  sub->can_loan_messages = false;
  sub->is_cft_enabled = false;
  return sub;
}

rmw_ret_t
rmw_destroy_subscription(rmw_node_t * node, rmw_subscription_t * subscription)
{
  CHECK_IMPL_ID(node, RMW_RET_INVALID_ARGUMENT);
  CHECK_IMPL_ID(subscription, RMW_RET_INVALID_ARGUMENT);
  auto * sd = static_cast<SubscriptionData *>(subscription->data);
  sd->running.store(false);
  if (sd->consume_thread.joinable()) {
    sd->consume_thread.join();
  }
  delete sd;
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(subscription->topic_name), rcutils_get_default_allocator().state);
  rmw_subscription_free(subscription);
  return RMW_RET_OK;
}

rmw_ret_t
rmw_subscription_count_matched_publishers(
  const rmw_subscription_t * subscription,
  size_t * count)
{
  CHECK_IMPL_ID(subscription, RMW_RET_INVALID_ARGUMENT);
  if (!count) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *count = 0;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_subscription_get_actual_qos(
  const rmw_subscription_t * subscription,
  rmw_qos_profile_t * qos)
{
  CHECK_IMPL_ID(subscription, RMW_RET_INVALID_ARGUMENT);
  if (!qos) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *qos = rmw_qos_profile_default;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_subscription_set_content_filter(
  rmw_subscription_t *,
  const rmw_subscription_content_filter_options_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_subscription_get_content_filter(
  const rmw_subscription_t *,
  rcutils_allocator_t *,
  rmw_subscription_content_filter_options_t *)
{
  return RMW_RET_UNSUPPORTED;
}

// --- take -------------------------------------------------------------------

static rmw_ret_t
take_serialized_bytes(
  const rmw_subscription_t * subscription,
  std::vector<uint8_t> & out,
  bool * taken)
{
  CHECK_IMPL_ID(subscription, RMW_RET_INVALID_ARGUMENT);
  if (!taken) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  auto * sd = static_cast<SubscriptionData *>(subscription->data);
  std::lock_guard<std::mutex> lock(sd->queue_mutex);
  if (sd->msg_queue.empty()) {
    *taken = false;
    return RMW_RET_OK;
  }
  out = std::move(sd->msg_queue.front());
  sd->msg_queue.pop();
  *taken = true;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_take(
  const rmw_subscription_t * subscription,
  void * ros_message,
  bool * taken,
  rmw_subscription_allocation_t * /* allocation */)
{
  if (!ros_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::vector<uint8_t> buf;
  rmw_ret_t ret = take_serialized_bytes(subscription, buf, taken);
  if (ret != RMW_RET_OK || !*taken) {
    return ret;
  }
  auto * sd = static_cast<SubscriptionData *>(subscription->data);
  if (!deserialize_message(buf, sd->type_support, ros_message)) {
    RMW_SET_ERROR_MSG("cdr_deserialize failed");
    return RMW_RET_ERROR;
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_take_with_info(
  const rmw_subscription_t * subscription,
  void * ros_message,
  bool * taken,
  rmw_message_info_t * message_info,
  rmw_subscription_allocation_t * allocation)
{
  if (!message_info) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *message_info = rmw_get_zero_initialized_message_info();
  return rmw_take(subscription, ros_message, taken, allocation);
}

rmw_ret_t
rmw_take_sequence(
  const rmw_subscription_t * subscription,
  size_t count,
  rmw_message_sequence_t * message_sequence,
  rmw_message_info_sequence_t * message_info_sequence,
  size_t * taken,
  rmw_subscription_allocation_t * allocation)
{
  if (!message_sequence || !message_info_sequence || !taken) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *taken = 0;
  for (size_t i = 0; i < count; i++) {
    bool t = false;
    rmw_ret_t ret = rmw_take(
      subscription, message_sequence->data[*taken], &t, allocation);
    if (ret != RMW_RET_OK) {
      return ret;
    }
    if (!t) {
      break;
    }
    message_info_sequence->data[*taken] = rmw_get_zero_initialized_message_info();
    (*taken)++;
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_take_serialized_message(
  const rmw_subscription_t * subscription,
  rmw_serialized_message_t * serialized_message,
  bool * taken,
  rmw_subscription_allocation_t * /* allocation */)
{
  if (!serialized_message) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::vector<uint8_t> buf;
  rmw_ret_t ret = take_serialized_bytes(subscription, buf, taken);
  if (ret != RMW_RET_OK || !*taken) {
    return ret;
  }
  if (serialized_message->buffer_capacity < buf.size()) {
    if (rmw_serialized_message_resize(serialized_message, buf.size()) != RMW_RET_OK) {
      return RMW_RET_BAD_ALLOC;
    }
  }
  std::memcpy(serialized_message->buffer, buf.data(), buf.size());
  serialized_message->buffer_length = buf.size();
  return RMW_RET_OK;
}

rmw_ret_t
rmw_take_serialized_message_with_info(
  const rmw_subscription_t * subscription,
  rmw_serialized_message_t * serialized_message,
  bool * taken,
  rmw_message_info_t * message_info,
  rmw_subscription_allocation_t * allocation)
{
  if (!message_info) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *message_info = rmw_get_zero_initialized_message_info();
  return rmw_take_serialized_message(subscription, serialized_message, taken, allocation);
}

rmw_ret_t
rmw_take_loaned_message(
  const rmw_subscription_t *, void **, bool *, rmw_subscription_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_take_loaned_message_with_info(
  const rmw_subscription_t *, void **, bool *,
  rmw_message_info_t *, rmw_subscription_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_return_loaned_message_from_subscription(const rmw_subscription_t *, void *)
{
  return RMW_RET_UNSUPPORTED;
}

// --- wait set ---------------------------------------------------------------

rmw_wait_set_t *
rmw_create_wait_set(rmw_context_t * context, size_t /* max_conditions */)
{
  if (!context || context->implementation_identifier != RMW_AMQP_ID) {
    RMW_SET_ERROR_MSG("invalid context");
    return nullptr;
  }
  auto * ws = rmw_wait_set_allocate();
  if (!ws) {
    return nullptr;
  }
  ws->implementation_identifier = RMW_AMQP_ID;
  ws->data = new WaitSetData();
  return ws;
}

rmw_ret_t
rmw_destroy_wait_set(rmw_wait_set_t * wait_set)
{
  CHECK_IMPL_ID(wait_set, RMW_RET_INVALID_ARGUMENT);
  delete static_cast<WaitSetData *>(wait_set->data);
  rmw_wait_set_free(wait_set);
  return RMW_RET_OK;
}

rmw_ret_t
rmw_wait(
  rmw_subscriptions_t * subscriptions,
  rmw_guard_conditions_t * guard_conditions,
  rmw_services_t * services,
  rmw_clients_t * clients,
  rmw_events_t * events,
  rmw_wait_set_t * wait_set,
  const rmw_time_t * wait_timeout)
{
  (void)services;
  (void)clients;
  (void)events;
  CHECK_IMPL_ID(wait_set, RMW_RET_INVALID_ARGUMENT);

  auto deadline = std::chrono::steady_clock::time_point::max();
  bool has_timeout = wait_timeout != nullptr;
  if (has_timeout) {
    auto ns = static_cast<int64_t>(wait_timeout->sec) * 1000000000LL +
      static_cast<int64_t>(wait_timeout->nsec);
    deadline = std::chrono::steady_clock::now() + std::chrono::nanoseconds(ns);
  }

  auto check_ready = [&]() -> bool {
    if (subscriptions) {
      for (size_t i = 0; i < subscriptions->subscriber_count; i++) {
        if (!subscriptions->subscribers[i]) {
          continue;
        }
        auto * sd = static_cast<SubscriptionData *>(subscriptions->subscribers[i]);
        std::lock_guard<std::mutex> lock(sd->queue_mutex);
        if (!sd->msg_queue.empty()) {
          return true;
        }
      }
    }
    if (guard_conditions) {
      for (size_t i = 0; i < guard_conditions->guard_condition_count; i++) {
        if (!guard_conditions->guard_conditions[i]) {
          continue;
        }
        auto * gcd = static_cast<GuardConditionData *>(guard_conditions->guard_conditions[i]);
        if (gcd->triggered.load()) {
          return true;
        }
      }
    }
    return false;
  };

  while (!check_ready()) {
    if (has_timeout && std::chrono::steady_clock::now() >= deadline) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  bool any_ready = false;

  if (subscriptions) {
    for (size_t i = 0; i < subscriptions->subscriber_count; i++) {
      if (!subscriptions->subscribers[i]) {
        continue;
      }
      auto * sd = static_cast<SubscriptionData *>(subscriptions->subscribers[i]);
      std::lock_guard<std::mutex> lock(sd->queue_mutex);
      if (sd->msg_queue.empty()) {
        subscriptions->subscribers[i] = nullptr;
      } else {
        any_ready = true;
      }
    }
  }

  if (guard_conditions) {
    for (size_t i = 0; i < guard_conditions->guard_condition_count; i++) {
      if (!guard_conditions->guard_conditions[i]) {
        continue;
      }
      auto * gcd = static_cast<GuardConditionData *>(guard_conditions->guard_conditions[i]);
      if (gcd->triggered.exchange(false)) {
        any_ready = true;
      } else {
        guard_conditions->guard_conditions[i] = nullptr;
      }
    }
  }

  return any_ready ? RMW_RET_OK : RMW_RET_TIMEOUT;
}

// --- service / client (unsupported) -----------------------------------------

rmw_client_t *
rmw_create_client(
  const rmw_node_t * node,
  const rosidl_service_type_support_t *,
  const char * service_name,
  const rmw_qos_profile_t *)
{
  if (!node || node->implementation_identifier != RMW_AMQP_ID) {
    return nullptr;
  }
  auto * client = rmw_client_allocate();
  if (!client) {return nullptr;}
  client->implementation_identifier = RMW_AMQP_ID;
  client->data = new ClientData();
  client->service_name = rcutils_strdup(service_name, rcutils_get_default_allocator());
  return client;
}

rmw_ret_t rmw_destroy_client(rmw_node_t *, rmw_client_t * client)
{
  if (!client || client->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  delete static_cast<ClientData *>(client->data);
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(client->service_name), rcutils_get_default_allocator().state);
  rmw_client_free(client);
  return RMW_RET_OK;
}

rmw_ret_t rmw_send_request(const rmw_client_t *, const void *, int64_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t rmw_take_response(const rmw_client_t *, rmw_service_info_t *, void *, bool * taken)
{
  if (taken) {*taken = false;}
  return RMW_RET_OK;
}

rmw_ret_t rmw_client_request_publisher_get_actual_qos(
  const rmw_client_t *, rmw_qos_profile_t * qos)
{
  if (qos) {*qos = rmw_qos_profile_default;}
  return RMW_RET_OK;
}

rmw_ret_t rmw_client_response_subscription_get_actual_qos(
  const rmw_client_t *, rmw_qos_profile_t * qos)
{
  if (qos) {*qos = rmw_qos_profile_default;}
  return RMW_RET_OK;
}

rmw_service_t *
rmw_create_service(
  const rmw_node_t * node,
  const rosidl_service_type_support_t *,
  const char * service_name,
  const rmw_qos_profile_t *)
{
  if (!node || node->implementation_identifier != RMW_AMQP_ID) {
    return nullptr;
  }
  auto * service = rmw_service_allocate();
  if (!service) {return nullptr;}
  service->implementation_identifier = RMW_AMQP_ID;
  service->data = new ServiceData();
  service->service_name = rcutils_strdup(service_name, rcutils_get_default_allocator());
  return service;
}

rmw_ret_t rmw_destroy_service(rmw_node_t *, rmw_service_t * service)
{
  if (!service || service->implementation_identifier != RMW_AMQP_ID) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  delete static_cast<ServiceData *>(service->data);
  rcutils_get_default_allocator().deallocate(
    const_cast<char *>(service->service_name), rcutils_get_default_allocator().state);
  rmw_service_free(service);
  return RMW_RET_OK;
}

rmw_ret_t rmw_take_request(
  const rmw_service_t *, rmw_service_info_t *, void *, bool * taken)
{
  if (taken) {*taken = false;}
  return RMW_RET_OK;
}

rmw_ret_t rmw_send_response(const rmw_service_t *, rmw_request_id_t *, void *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t rmw_service_request_subscription_get_actual_qos(
  const rmw_service_t *, rmw_qos_profile_t * qos)
{
  if (qos) {*qos = rmw_qos_profile_default;}
  return RMW_RET_OK;
}

rmw_ret_t rmw_service_response_publisher_get_actual_qos(
  const rmw_service_t *, rmw_qos_profile_t * qos)
{
  if (qos) {*qos = rmw_qos_profile_default;}
  return RMW_RET_OK;
}

// --- introspection (stub) ---------------------------------------------------

rmw_ret_t
rmw_get_node_names(
  const rmw_node_t *, rcutils_string_array_t * node_names,
  rcutils_string_array_t * node_namespaces)
{
  if (!node_names || !node_namespaces) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *node_names = rcutils_get_zero_initialized_string_array();
  *node_namespaces = rcutils_get_zero_initialized_string_array();
  return RMW_RET_OK;
}

rmw_ret_t
rmw_get_node_names_with_enclaves(
  const rmw_node_t *, rcutils_string_array_t * node_names,
  rcutils_string_array_t * node_namespaces, rcutils_string_array_t * enclaves)
{
  (void)enclaves;
  return rmw_get_node_names(nullptr, node_names, node_namespaces);
}

rmw_ret_t
rmw_count_publishers(const rmw_node_t *, const char *, size_t * count)
{
  if (!count) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *count = 0;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_count_subscribers(const rmw_node_t *, const char *, size_t * count)
{
  if (!count) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *count = 0;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_get_gid_for_publisher(const rmw_publisher_t * publisher, rmw_gid_t * gid)
{
  CHECK_IMPL_ID(publisher, RMW_RET_INVALID_ARGUMENT);
  if (!gid) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  gid->implementation_identifier = RMW_AMQP_ID;
  std::memset(gid->data, 0, RMW_GID_STORAGE_SIZE);
  return RMW_RET_OK;
}

rmw_ret_t
rmw_compare_gids_equal(const rmw_gid_t * gid1, const rmw_gid_t * gid2, bool * equal)
{
  if (!gid1 || !gid2 || !equal) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *equal = std::memcmp(gid1->data, gid2->data, RMW_GID_STORAGE_SIZE) == 0;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_service_server_is_available(const rmw_node_t *, const rmw_client_t *, bool * available)
{
  if (!available) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  *available = false;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_set_log_severity(rmw_log_severity_t severity)
{
  (void)severity;
  return RMW_RET_OK;
}

rmw_ret_t
rmw_get_topic_names_and_types(
  const rmw_node_t *, rcutils_allocator_t *, bool,
  rmw_names_and_types_t * topic_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(topic_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_service_names_and_types(
  const rmw_node_t *, rcutils_allocator_t *,
  rmw_names_and_types_t * service_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(service_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_publisher_names_and_types_by_node(
  const rmw_node_t *, rcutils_allocator_t *,
  const char *, const char *, bool,
  rmw_names_and_types_t * topic_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(topic_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_subscriber_names_and_types_by_node(
  const rmw_node_t *, rcutils_allocator_t *,
  const char *, const char *, bool,
  rmw_names_and_types_t * topic_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(topic_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_service_names_and_types_by_node(
  const rmw_node_t *, rcutils_allocator_t *,
  const char *, const char *,
  rmw_names_and_types_t * service_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(service_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_client_names_and_types_by_node(
  const rmw_node_t *, rcutils_allocator_t *,
  const char *, const char *,
  rmw_names_and_types_t * service_names_and_types)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_names_and_types_init(service_names_and_types, 0, &alloc);
}

rmw_ret_t
rmw_get_publishers_info_by_topic(
  const rmw_node_t *, rcutils_allocator_t *, const char *, bool,
  rmw_topic_endpoint_info_array_t * publishers_info)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_topic_endpoint_info_array_init_with_size(publishers_info, 0, &alloc);
}

rmw_ret_t
rmw_get_subscriptions_info_by_topic(
  const rmw_node_t *, rcutils_allocator_t *, const char *, bool,
  rmw_topic_endpoint_info_array_t * subscriptions_info)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  return rmw_topic_endpoint_info_array_init_with_size(subscriptions_info, 0, &alloc);
}

rmw_ret_t
rmw_get_network_flow_endpoints(
  const rmw_publisher_t *, rcutils_allocator_t *,
  rmw_network_flow_endpoint_array_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_subscription_get_network_flow_endpoints(
  const rmw_subscription_t *, rcutils_allocator_t *,
  rmw_network_flow_endpoint_array_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_subscription_set_on_new_message_callback(
  rmw_subscription_t *, rmw_event_callback_t, const void *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_publisher_event_init(rmw_event_t *, const rmw_publisher_t *, rmw_event_type_t)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_subscription_event_init(rmw_event_t *, const rmw_subscription_t *, rmw_event_type_t)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_take_event(const rmw_event_t *, void *, bool *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_event_set_callback(rmw_event_t *, rmw_event_callback_t, const void *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_publish_loaned_message(
  const rmw_publisher_t *, void *, rmw_publisher_allocation_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_qos_profile_check_compatible(
  const rmw_qos_profile_t,
  const rmw_qos_profile_t,
  rmw_qos_compatibility_type_t * compatibility,
  char * reason,
  size_t reason_size)
{
  if (compatibility) {
    *compatibility = RMW_QOS_COMPATIBILITY_OK;
  }
  if (reason && reason_size > 0) {
    reason[0] = '\0';
  }
  return RMW_RET_OK;
}

rmw_ret_t
rmw_publisher_get_network_flow_endpoints(
  const rmw_publisher_t *,
  rcutils_allocator_t *,
  rmw_network_flow_endpoint_array_t *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_service_set_on_new_request_callback(
  rmw_service_t *, rmw_event_callback_t, const void *)
{
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t
rmw_client_set_on_new_response_callback(
  rmw_client_t *, rmw_event_callback_t, const void *)
{
  return RMW_RET_UNSUPPORTED;
}

bool
rmw_feature_supported(rmw_feature_t feature)
{
  (void)feature;
  return false;
}

}  // extern "C"
