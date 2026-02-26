#include "src/server/raft.h"
#include "src/server/async_client_pool.h"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {
const char* getenvOrNull(const char* key) {
  const char* val = std::getenv(key);
  return (val && *val) ? val : nullptr;
}

std::vector<std::string> buildEnsembleFromStatefulSet(
    int replicas,
    const std::string& statefulset,
    const std::string& headless_svc,
    const std::string& ns,
    const std::string& port) {
  std::vector<std::string> ensemble;
  ensemble.reserve(static_cast<size_t>(replicas > 0 ? replicas : 0));
  for (int i = 0; i < replicas; ++i) {
    std::ostringstream addr;
    addr << statefulset << "-" << i << "." << headless_svc << "."
         << ns << ".svc.cluster.local";
    ensemble.push_back(addr.str());
  }
  return ensemble;
}

int parseOrdinalFromHostname(const std::string& hostname) {
  auto pos = hostname.rfind('-');
  if (pos == std::string::npos || pos + 1 >= hostname.size()) {
    return -1;
  }
  try {
    return std::stoi(hostname.substr(pos + 1));
  } catch (...) {
    return -1;
  }
}
}  // namespace

int main(int argc, char** argv) {
  const char* env_replicas = getenvOrNull("REPLICAS");
  const char* env_statefulset = getenvOrNull("STATEFULSET_NAME");
  const char* env_headless = getenvOrNull("HEADLESS_SVC");
  const char* env_ns = getenvOrNull("NAMESPACE");
  const char* env_port = getenvOrNull("RAFT_PORT");
  const char* env_hostname = getenvOrNull("HOSTNAME");
  const char* env_id = getenvOrNull("RAFT_ID");

  std::string listen_addr;
  std::vector<std::string> ensemble;
  std::string port_str;
  int32_t ordinal = -1;
  int32_t numReplicas = 0;

  if (!(env_replicas && env_statefulset && env_headless && env_ns && env_port &&
        env_hostname)) {
    std::cerr << "Missing envs. Required: REPLICAS, STATEFULSET_NAME, "
                 "HEADLESS_SVC, NAMESPACE, RAFT_PORT, HOSTNAME\n";
    return 1;
  }

  int replicas = std::stoi(env_replicas);
  int ord = parseOrdinalFromHostname(env_hostname);
  if (replicas <= 0 || ord < 0 || ord >= replicas) {
    std::cerr << "Invalid REPLICAS or HOSTNAME for StatefulSet\n";
    return 1;
  }
  ordinal = static_cast<int32_t>(ord);
  numReplicas = static_cast<int32_t>(replicas);
  port_str = env_port;
  listen_addr = std::string("0.0.0.0:") + env_port;
  ensemble = buildEnsembleFromStatefulSet(
      replicas, env_statefulset, env_headless, env_ns, env_port);

  std::string node_id = env_id ? env_id : std::to_string(ordinal);

  simple_raft::AsyncClientPool pool(port_str, ensemble, ordinal);
  pool.run();
  simple_raft::RaftState state(node_id, ordinal, numReplicas, pool);
  simple_raft::RaftServer server(listen_addr, &state);
  server.start();

  // Keep main thread alive.
  while (true) {
    std::this_thread::sleep_for(std::chrono::seconds(60));
  }

  return 0;
}
