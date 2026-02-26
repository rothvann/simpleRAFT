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
}  // namespace

RaftClient::RaftClient(std::shared_ptr<grpc::Channel> channel)
    : stub_(Raft::NewStub(std::move(channel))) {}

bool RaftClient::write(const std::string& key, const std::string& value,
                       std::string* leader_id) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + clientTimeout());
  auto stream = stub_->Connect(&ctx);
  if (!stream) {
    return false;
  }

  RaftMessage msg;
  auto* req = msg.mutable_write_request();
  req->set_key(key);
  req->set_value(value);

  std::cerr << "[send] WriteRequest key=" << key << " value=" << value << "\n";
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
  if (leader_id) {
    *leader_id = resp.leader_id();
  }
  stream->WritesDone();
  stream->Finish();
  return resp.success();
}

bool RaftClient::read(const std::string& key, std::string* value,
                      std::string* leader_id) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + clientTimeout());
  auto stream = stub_->Connect(&ctx);
  if (!stream) {
    return false;
  }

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
  if (value) {
    *value = resp.value();
  }
  if (leader_id) {
    *leader_id = resp.leader_id();
  }
  stream->WritesDone();
  stream->Finish();
  return true;
}

}  // namespace simple_raft
