load("@rules_proto//proto:defs.bzl", "proto_library")
load("@com_google_protobuf//bazel:cc_proto_library.bzl", "cc_proto_library")
load("@grpc//bazel:cc_grpc_library.bzl", "cc_grpc_library")


proto_library(
    name = "raft_proto",
    srcs = ["raft.proto"],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "raft_cc_proto",
    deps = [":raft_proto"],
    visibility = ["//visibility:public"],
)

cc_grpc_library(
    name = "raft_cc_grpc",
    srcs = [":raft_proto"],
    grpc_only = True,
    deps = [":raft_cc_proto"],
    visibility = ["//visibility:public"],
)
