#include "src/client/raft_client.h"

#include <grpcpp/grpcpp.h>

#include <iostream>
#include <optional>
#include <string>

namespace {

struct Args {
  std::string addr;
  std::string op;
  std::string key;
  std::string value;
};

void printUsage() {
  std::cerr << "Usage: raft_client <addr> <read|write> <key> [value]\n";
}

std::optional<Args> parseArgs(int argc, char** argv) {
  if (argc < 4) {
    return std::nullopt;
  }
  Args args;
  args.addr = argv[1];
  args.op = argv[2];
  args.key = argv[3];
  if (argc >= 5) {
    args.value = argv[4];
  }
  return args;
}

int handleWrite(simple_raft::RaftClient& client, const Args& args) {
  if (args.value.empty()) {
    std::cerr << "Usage: raft_client <addr> write <key> <value>\n";
    return 1;
  }
  std::string leader;
  bool ok = client.write(args.key, args.value, &leader);
  std::cout << (ok ? "ok" : "error");
  if (!leader.empty()) {
    std::cout << " (leader=" << leader << ")";
  }
  std::cout << "\n";
  return ok ? 0 : 2;
}

int handleRead(simple_raft::RaftClient& client, const Args& args) {
  std::string out;
  std::string leader;
  bool ok = client.read(args.key, &out, &leader);
  if (!ok) {
    std::cerr << "error\n";
    return 2;
  }
  std::cout << out;
  if (!leader.empty()) {
    std::cout << " (leader=" << leader << ")";
  }
  std::cout << "\n";
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  auto args = parseArgs(argc, argv);
  if (!args.has_value()) {
    printUsage();
    return 1;
  }

  auto channel =
      grpc::CreateChannel(args->addr, grpc::InsecureChannelCredentials());
  simple_raft::RaftClient client(channel);

  if (args->op == "write") {
    return handleWrite(client, *args);
  }

  if (args->op == "read") {
    return handleRead(client, *args);
  }

  std::cerr << "Unknown op: " << args->op << "\n";
  return 1;
}
