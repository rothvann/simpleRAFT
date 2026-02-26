#include "src/client/raft_client.h"

#include <chrono>
#include <cstdlib>
#include <iostream>

namespace simple_raft {

namespace {
std::chrono::milliseconds clientTimeout() {
  const char* env = std::getenv("RAFT_CLIENT_TIMEOUT_MS");
  if (env && *env) {
    try {
      int ms = std::stoi(env);
      if (ms > 0) {
        return std::chrono::milliseconds(ms);
      }
    } catch (...) {
    }
  }
  return std::chrono::milliseconds(3000);
}

std::string getEnvOrDefault(const char* key, const char* def) {
  const char* env = std::getenv(key);
  return (env && *env) ? env : def;
}

std::string buildDefaultAddress() {
  const std::string statefulset =
      getEnvOrDefault("STATEFULSET_NAME", "raft");
  const std::string headless = getEnvOrDefault("HEADLESS_SVC", "raft-headless");
  const std::string ns = getEnvOrDefault("NAMESPACE", "default");
  const std::string port = getEnvOrDefault("RAFT_PORT", "50051");
  return statefulset + "-0." + headless + "." + ns + ".svc.cluster.local:" +
      port;
}

std::string initialLeaderHint() {
  const char* env = std::getenv("RAFT_CLIENT_LEADER_ID");
  if (env && *env) {
    return env;
  }
  return "0";
}

}  // namespace

RaftClient::RaftClient()
    : addr_(buildDefaultAddress()),
      leader_hint_(initialLeaderHint()) {
  setTargetAddress(initialTargetAddress());
}

RaftClient::RaftClient(std::string addr)
    : addr_(std::move(addr)),
      leader_hint_(initialLeaderHint()) {
  setTargetAddress(initialTargetAddress());
}

RaftClient::RaftClient(std::shared_ptr<grpc::Channel> channel)
    : stub_(Raft::NewStub(std::move(channel))) {}

void RaftClient::setTargetAddress(const std::string& addr) {
  addr_ = addr;
  auto channel = grpc::CreateChannel(addr_, grpc::InsecureChannelCredentials());
  stub_ = Raft::NewStub(std::move(channel));
}

std::string RaftClient::resolveLeaderAddress(const std::string& current_addr,
                                             const std::string& leader_id) {
  if (leader_id.empty()) {
    return current_addr;
  }
  if (leader_id.find(':') != std::string::npos) {
    return leader_id;
  }

  std::string host = current_addr;
  std::string port;
  const auto colon = current_addr.rfind(':');
  if (colon != std::string::npos) {
    host = current_addr.substr(0, colon);
    port = current_addr.substr(colon + 1);
  }

  const auto dot = host.find('.');
  if (dot != std::string::npos) {
    std::string short_name = host.substr(0, dot);
    std::string suffix = host.substr(dot);
    const auto dash = short_name.rfind('-');
    if (dash != std::string::npos) {
      short_name = short_name.substr(0, dash);
    }
    host = short_name + "-" + leader_id + suffix;
  } else {
    host = leader_id;
  }

  if (!port.empty()) {
    return host + ":" + port;
  }
  return host;
}

std::string RaftClient::initialTargetAddress() const {
  if (leader_hint_.empty() || addr_.empty()) {
    return addr_;
  }
  return resolveLeaderAddress(addr_, leader_hint_);
}

bool RaftClient::write(const std::string& key, const std::string& value,
                       std::string* leader_id) {
  return performWithRetry(
      [&](grpc::ClientReaderWriter<RaftMessage, RaftMessage>* stream,
          std::string& last_leader,
          std::string*) {
        RaftMessage msg;
        auto* req = msg.mutable_write_request();
        req->set_key(key);
        req->set_value(value);

        std::cerr << "[send] WriteRequest key=" << key
                  << " value=" << value << "\n";
        if (!stream->Write(msg)) {
          return false;
        }

        RaftMessage respMsg;
        if (!stream->Read(&respMsg) || !respMsg.has_write_response()) {
          std::cerr << "[recv] no WriteResponse\n";
          return false;
        }
        const auto& resp = respMsg.write_response();
        std::cerr << "[recv] WriteResponse success=" << resp.success()
                  << " leader=" << resp.leader_id() << "\n";
        last_leader = resp.leader_id();
        return resp.success();
      },
      leader_id,
      nullptr);
}

bool RaftClient::read(const std::string& key, std::string* value,
                      std::string* leader_id) {
  return performWithRetry(
      [&](grpc::ClientReaderWriter<RaftMessage, RaftMessage>* stream,
          std::string& last_leader,
          std::string* out_value) {
        RaftMessage msg;
        msg.mutable_read_request()->set_key(key);
        std::cerr << "[send] ReadRequest key=" << key << "\n";
        if (!stream->Write(msg)) {
          return false;
        }

        RaftMessage respMsg;
        if (!stream->Read(&respMsg) || !respMsg.has_read_response()) {
          std::cerr << "[recv] no ReadResponse\n";
          return false;
        }

        const auto& resp = respMsg.read_response();
        std::cerr << "[recv] ReadResponse value=" << resp.value()
                  << " leader=" << resp.leader_id() << "\n";
        last_leader = resp.leader_id();
        if (out_value) {
          *out_value = resp.value();
        }
        return true;
      },
      leader_id,
      value);
}

bool RaftClient::performWithRetry(
    const std::function<bool(grpc::ClientReaderWriter<RaftMessage, RaftMessage>*,
                             std::string&,
                             std::string*)>& op,
    std::string* leader_id,
    std::string* value) {
  std::string current_addr = initialTargetAddress();
  std::string last_leader;

  while (true) {
    if (!current_addr.empty()) {
      setTargetAddress(current_addr);
    }

    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + clientTimeout());
    auto stream = stub_->Connect(&ctx);
    if (!stream) {
      std::cerr << "[recv] no stream\n";
      return false;
    }

    const bool ok = op(stream.get(), last_leader, value);
    stream->WritesDone();
    const grpc::Status status = stream->Finish();
    if (!status.ok()) {
      return false;
    }
    if (ok) {
      if (leader_id) {
        *leader_id = last_leader;
      }
      return true;
    }

    if (last_leader.empty()) {
      if (leader_id) {
        *leader_id = last_leader;
      }
      return false;
    }
    leader_hint_ = last_leader;
    const std::string next_addr =
        resolveLeaderAddress(current_addr, last_leader);
    if (next_addr.empty() || next_addr == current_addr) {
      if (leader_id) {
        *leader_id = last_leader;
      }
      return false;
    }
    current_addr = next_addr;
  }

  if (leader_id) {
    *leader_id = last_leader;
  }
  return false;
}

}  // namespace simple_raft
