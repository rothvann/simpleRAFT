load("@rules_cc//cc:defs.bzl", "cc_binary", "cc_library")

cc_library(
    name = "raft_server_lib",
    srcs = ["server/raft_state.cpp"],
    hdrs = [
        "server/async_client_pool.h",
        "server/client_request_handler.h",
        "server/async_server.h",
        "server/raft.h",
        "server/raft_message_sender.h",
        "server/raft_state.h",
        "server/request_handler.h",
        "server/server_handler_manager.h",
        "server/server_request_handler.h",
        "server/timer.h",
    ],
    deps = [
        "//proto:raft_cc_grpc",
        "@grpc//:grpc++",
    ],
    visibility = ["//visibility:public"],
)

cc_library(
    name = "raft_client_lib",
    srcs = ["client/raft_client.cpp"],
    hdrs = ["client/raft_client.h"],
    deps = [
        "//proto:raft_cc_grpc",
        "@grpc//:grpc++",
    ],
    visibility = ["//visibility:public"],
)

cc_binary(
    name = "raft_server",
    srcs = ["server/main.cpp"],
    deps = [":raft_server_lib"],
    visibility = ["//visibility:public"],
)

cc_binary(
    name = "raft_client",
    srcs = ["client/main.cpp"],
    deps = [":raft_client_lib"],
    visibility = ["//visibility:public"],
)
