#include "raftpd/server/pd_config.h"

#include <charconv>
#include <fstream>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace raftpd {
namespace {

using Values = std::unordered_map<std::string, std::string>;

std::string_view Trim(std::string_view value) {
  const size_t begin = value.find_first_not_of(" \t\r");
  if (begin == std::string_view::npos) {
    return {};
  }
  const size_t end = value.find_last_not_of(" \t\r");
  return value.substr(begin, end - begin + 1);
}

template <typename Integer>
raftkv::Status ParseUnsigned(
    std::string_view text, Integer* output) {
  if (text.empty() || output == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd config integer is empty");
  }
  Integer parsed = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != text.data() + text.size()) {
    return raftkv::Status::InvalidArgument(
        "pd config integer is invalid: " + std::string(text));
  }
  *output = parsed;
  return raftkv::Status::OK();
}

raftkv::Status ParseAddress(std::string_view text) {
  const std::string_view address = Trim(text);
  std::string_view host;
  std::string_view port;
  if (!address.empty() && address.front() == '[') {
    const size_t close = address.find("]:");
    if (close == std::string_view::npos) {
      return raftkv::Status::InvalidArgument(
          "pd config address is invalid: " + std::string(address));
    }
    host = address.substr(1, close - 1);
    port = address.substr(close + 2);
  } else {
    const size_t separator = address.rfind(':');
    if (separator == std::string_view::npos ||
        separator == 0 ||
        address.find(':') != separator) {
      return raftkv::Status::InvalidArgument(
          "pd config address is invalid: " + std::string(address));
    }
    host = address.substr(0, separator);
    port = address.substr(separator + 1);
  }
  if (host.empty() || port.empty()) {
    return raftkv::Status::InvalidArgument(
        "pd config address is invalid: " + std::string(address));
  }

  uint32_t port_number = 0;
  const raftkv::Status status =
      ParseUnsigned(port, &port_number);
  if (!status.ok() || port_number == 0 || port_number > 65535) {
    return raftkv::Status::InvalidArgument(
        "pd config port is invalid: " + std::string(address));
  }
  return raftkv::Status::OK();
}

raftkv::Status ParsePeers(
    std::string_view text, std::vector<PdPeer>* peers) {
  if (peers == nullptr || Trim(text).empty()) {
    return raftkv::Status::InvalidArgument(
        "pd config peers are empty");
  }
  std::vector<PdPeer> parsed;
  std::unordered_set<uint64_t> node_ids;
  std::unordered_set<std::string> addresses;
  size_t begin = 0;
  while (begin <= text.size()) {
    const size_t end = text.find(',', begin);
    const std::string_view item = Trim(
        text.substr(begin, end == std::string_view::npos
                               ? text.size() - begin
                               : end - begin));
    const size_t separator = item.find('@');
    if (item.empty() || separator == std::string_view::npos ||
        separator == 0 || separator + 1 == item.size()) {
      return raftkv::Status::InvalidArgument(
          "pd config peer is invalid");
    }
    const std::string_view id_text = Trim(item.substr(0, separator));
    const std::string_view address_text =
        Trim(item.substr(separator + 1));
    uint64_t node_id = 0;
    raftkv::Status status =
        ParseUnsigned(id_text, &node_id);
    if (!status.ok() || node_id == 0) {
      return raftkv::Status::InvalidArgument(
          "pd config peer id is invalid");
    }
    status = ParseAddress(address_text);
    if (!status.ok()) {
      return status;
    }
    const std::string address(address_text);
    if (!node_ids.insert(node_id).second ||
        !addresses.insert(address).second) {
      return raftkv::Status::InvalidArgument(
          "pd config peer is duplicated");
    }
    parsed.push_back(PdPeer{node_id, address});
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
  }
  *peers = std::move(parsed);
  return raftkv::Status::OK();
}

raftkv::Status ApplyValue(
    const std::string& key, std::string_view text,
    PdConfig* config) {
  if (config == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd config output is null");
  }
  const std::string_view value = Trim(text);
  if (value.empty()) {
    return raftkv::Status::InvalidArgument(
        "pd config value is empty: " + key);
  }

  raftkv::Status status;
  if (key == "node_id") {
    status = ParseUnsigned(value, &config->node_id);
  } else if (key == "listen_address") {
    config->listen_address = std::string(value);
    status = raftkv::Status::OK();
  } else if (key == "pd_peers") {
    status = ParsePeers(value, &config->pd_peers);
  } else if (key == "data_dir") {
    config->data_dir = std::string(value);
    status = raftkv::Status::OK();
  } else if (key == "max_replicas") {
    status = ParseUnsigned(value, &config->max_replicas);
  } else if (key == "schedule_interval_ms") {
    status = ParseUnsigned(
        value, &config->schedule_interval_ms);
  } else if (key == "store_heartbeat_timeout_ms") {
    status = ParseUnsigned(
        value, &config->store_heartbeat_timeout_ms);
  } else if (key == "max_pending_operators") {
    status = ParseUnsigned(
        value, &config->max_pending_operators);
  } else if (key == "tso_lease_window_ms") {
    status = ParseUnsigned(
        value, &config->tso_lease_window_ms);
  } else if (key == "balance_tolerance") {
    status = ParseUnsigned(
        value, &config->balance_tolerance);
  } else if (key == "max_region_size_bytes") {
    status = ParseUnsigned(
        value, &config->max_region_size_bytes);
  } else if (key == "max_region_write_qps") {
    status = ParseUnsigned(
        value, &config->max_region_write_qps);
  } else {
    return raftkv::Status::InvalidArgument(
        "unknown pd config key: " + key);
  }
  return status;
}

raftkv::Status ParseValues(
    std::istream& input, Values* values) {
  if (values == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd config values are null");
  }
  std::string line;
  size_t line_number = 0;
  while (std::getline(input, line)) {
    ++line_number;
    const std::string_view trimmed = Trim(line);
    if (trimmed.empty() || trimmed.front() == '#') {
      continue;
    }
    const size_t separator = trimmed.find('=');
    if (separator == std::string_view::npos) {
      return raftkv::Status::InvalidArgument(
          "pd config line has no '=': " +
          std::to_string(line_number));
    }
    const std::string key(
        Trim(trimmed.substr(0, separator)));
    const std::string_view value =
        Trim(trimmed.substr(separator + 1));
    if (key.empty() || value.empty()) {
      return raftkv::Status::InvalidArgument(
          "pd config key or value is empty: " +
          std::to_string(line_number));
    }
    if (!values->emplace(key, std::string(value)).second) {
      return raftkv::Status::InvalidArgument(
          "pd config key is duplicated: " + key);
    }
  }
  if (!input.eof()) {
    return raftkv::Status::IOError(
        "failed while reading pd config");
  }
  return raftkv::Status::OK();
}

raftkv::Status LoadConfigFile(
    const std::string& path, PdConfig* config) {
  if (path.empty() || config == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd config path or output is empty");
  }
  std::ifstream input(path);
  if (!input) {
    return raftkv::Status::IOError(
        "cannot open pd config: " + path);
  }

  Values values;
  raftkv::Status status = ParseValues(input, &values);
  if (!status.ok()) {
    return status;
  }
  for (const auto& [key, value] : values) {
    status = ApplyValue(key, value, config);
    if (!status.ok()) {
      return status;
    }
  }
  return raftkv::Status::OK();
}

raftkv::Status CliKey(
    std::string_view name, std::string* key) {
  if (name == "node-id") {
    *key = "node_id";
  } else if (name == "listen" ||
             name == "listen-address") {
    *key = "listen_address";
  } else if (name == "peers") {
    *key = "pd_peers";
  } else if (name == "data-dir") {
    *key = "data_dir";
  } else if (name == "max-replicas") {
    *key = "max_replicas";
  } else if (name == "schedule-interval-ms") {
    *key = "schedule_interval_ms";
  } else if (name == "store-heartbeat-timeout-ms") {
    *key = "store_heartbeat_timeout_ms";
  } else if (name == "max-pending-operators") {
    *key = "max_pending_operators";
  } else if (name == "tso-lease-window-ms") {
    *key = "tso_lease_window_ms";
  } else if (name == "balance-tolerance") {
    *key = "balance_tolerance";
  } else if (name == "max-region-size-bytes") {
    *key = "max_region_size_bytes";
  } else if (name == "max-region-write-qps") {
    *key = "max_region_write_qps";
  } else {
    return raftkv::Status::InvalidArgument(
        "unknown pd option: --" + std::string(name));
  }
  return raftkv::Status::OK();
}

}  // namespace

raftkv::Status ValidatePdConfig(const PdConfig& config) {
  if (config.node_id == 0) {
    return raftkv::Status::InvalidArgument(
        "pd node id must be positive");
  }
  raftkv::Status status =
      ParseAddress(config.listen_address);
  if (!status.ok()) {
    return status;
  }
  if (config.data_dir.empty()) {
    return raftkv::Status::InvalidArgument(
        "pd data directory is empty");
  }
  if (config.max_replicas == 0 ||
      config.schedule_interval_ms == 0 ||
      config.store_heartbeat_timeout_ms == 0 ||
      config.max_pending_operators == 0 ||
      config.tso_lease_window_ms == 0 ||
      config.max_region_size_bytes == 0) {
    return raftkv::Status::InvalidArgument(
        "pd runtime configuration is invalid");
  }

  std::unordered_set<uint64_t> node_ids;
  std::unordered_set<std::string> addresses;
  for (const PdPeer& peer : config.pd_peers) {
    if (peer.node_id == 0 ||
        !node_ids.insert(peer.node_id).second ||
        !addresses.insert(peer.address).second) {
      return raftkv::Status::InvalidArgument(
          "pd peer configuration is invalid");
    }
    status = ParseAddress(peer.address);
    if (!status.ok()) {
      return status;
    }
  }
  return raftkv::Status::OK();
}

raftkv::Status LoadPdConfigFile(
    const std::string& path, PdConfig* config) {
  if (config == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd config output is null");
  }
  PdConfig parsed = *config;
  raftkv::Status status = LoadConfigFile(path, &parsed);
  if (status.ok()) {
    status = ValidatePdConfig(parsed);
  }
  if (status.ok()) {
    *config = std::move(parsed);
  }
  return status;
}

raftkv::Status ParsePdCommandLine(
    int argc, char** argv, PdConfig* config,
    bool* help_requested) {
  if (argc <= 0 || argv == nullptr ||
      config == nullptr || help_requested == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd command line arguments are null");
  }
  *help_requested = false;
  for (int i = 1; i < argc; ++i) {
    if (argv[i] != nullptr &&
        std::string_view(argv[i]) == "--help") {
      *help_requested = true;
      return raftkv::Status::OK();
    }
  }

  Values overrides;
  std::unordered_set<std::string> seen;
  std::string config_path;
  for (int i = 1; i < argc; ++i) {
    if (argv[i] == nullptr) {
      return raftkv::Status::InvalidArgument(
          "pd command line argument is null");
    }
    const std::string_view argument(argv[i]);
    if (argument.size() < 3 ||
        argument.substr(0, 2) != "--") {
      return raftkv::Status::InvalidArgument(
          "pd option must start with --");
    }
    const size_t separator = argument.find('=');
    const std::string_view name = argument.substr(
        2, separator == std::string_view::npos
               ? argument.size() - 2
               : separator - 2);
    std::string_view value;
    if (separator == std::string_view::npos) {
      if (i + 1 >= argc || argv[i + 1] == nullptr) {
        return raftkv::Status::InvalidArgument(
            "pd option requires a value: --" +
            std::string(name));
      }
      value = argv[++i];
    } else {
      value = argument.substr(separator + 1);
    }
    if (name.empty() || value.empty()) {
      return raftkv::Status::InvalidArgument(
          "pd option name or value is empty");
    }

    if (name == "config") {
      if (!seen.insert("config").second) {
        return raftkv::Status::InvalidArgument(
            "pd option is duplicated: --config");
      }
      config_path = std::string(value);
      continue;
    }

    std::string key;
    raftkv::Status status = CliKey(name, &key);
    if (!status.ok()) {
      return status;
    }
    if (!seen.insert(key).second) {
      return raftkv::Status::InvalidArgument(
          "pd option is duplicated: --" +
          std::string(name));
    }
    overrides.emplace(key, std::string(value));
  }

  PdConfig parsed = *config;
  if (!config_path.empty()) {
    raftkv::Status status =
        LoadConfigFile(config_path, &parsed);
    if (!status.ok()) {
      return status;
    }
  }
  for (const auto& [key, value] : overrides) {
    const raftkv::Status status =
        ApplyValue(key, value, &parsed);
    if (!status.ok()) {
      return status;
    }
  }
  const raftkv::Status status = ValidatePdConfig(parsed);
  if (status.ok()) {
    *config = std::move(parsed);
  }
  return status;
}

}  // namespace raftpd
