load("@rules_cc//cc:defs.bzl", "cc_test")

cc_test(
    name = "raft_state_test",
    srcs = ["raft_state_test.cpp"],
    deps = [
        "//src:raft_server_lib",
        "@googletest//:gtest",
        "@googletest//:gtest_main",
    ],
)
