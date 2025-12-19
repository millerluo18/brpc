// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// A client sending requests to server every 1 second.

#include <gflags/gflags.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <brpc/channel.h>
#include "echo.pb.h"

DEFINE_string(attachment, "", "Carry this along with requests");
DEFINE_string(protocol, "baidu_std", "Protocol type. Defined in src/brpc/options.proto");
DEFINE_string(connection_type, "pooled", "Connection type. Available values: single, pooled, short");
DEFINE_string(server, "0.0.0.0:8000", "IP Address of server");
DEFINE_string(load_balancer, "", "The algorithm for load balancing");
DEFINE_int32(timeout_ms, 100, "RPC timeout in milliseconds");
DEFINE_int32(max_retry, 3, "Max retries(not including the first RPC)");
DEFINE_int32(interval_ms, 1000, "Milliseconds between consecutive requests");

namespace brpc {
DECLARE_int32(max_connection_pool_size);
DECLARE_int32(max_connection_multiple_size);
DECLARE_int32(gap_threshold_for_multiple_connections);
} // namespace brpc

#define VOS_MILLSECOND_PER_SECOND 1000        /* 定义每秒钟多少个毫秒 */
#define VOS_MICROSECOND_PER_MILLSECOND 1000   /* 定义每毫秒钟多少个微秒 */
#define VOS_NANOSECOND_PER_MICROSECOND 1000   /* 定义每微秒多少个纳秒 */
#define THREAD_NUM 20
#define MSG_NUM 1000
butil::atomic<uint32_t> g_rspNum(0);

/* 获取当前系统时间戳 */
uint64_t PT_GetTimeUs(void)
{
    struct timespec stTp;
    uint64_t ullRet;

    clock_gettime(CLOCK_MONOTONIC, &stTp);
    ullRet = ((uint64_t)stTp.tv_sec * VOS_MILLSECOND_PER_SECOND * VOS_MICROSECOND_PER_MILLSECOND) +
        ((uint64_t)stTp.tv_nsec / VOS_NANOSECOND_PER_MICROSECOND);

    return ullRet;
}

void PtResultOutputPrint(uint64_t startTime, uint64_t endTime)
{
    float useSpend = (endTime - startTime) / (float)VOS_NANOSECOND_PER_MICROSECOND;
    float result = THREAD_NUM * MSG_NUM / useSpend;
    std::cout << "Result: thread(" << THREAD_NUM << "), msg num(" << MSG_NUM << "), " << result <<
        "kops" << std::endl;
    return;
}

void HandleEchoResponse(
        brpc::Controller* cntl,
        example::EchoResponse* response) {
    // std::unique_ptr makes sure cntl/response will be deleted before returning.
    std::unique_ptr<brpc::Controller> cntl_guard(cntl);
    std::unique_ptr<example::EchoResponse> response_guard(response);

    if (cntl->Failed()) {
        LOG(WARNING) << "Fail to send EchoRequest, " << cntl->ErrorText();
        return;
    }
    g_rspNum.fetch_add(1, butil::memory_order_relaxed);
    LOG(INFO) << "Received response from " << cntl->remote_side()
        << ": " << response->message() << " (attached="
        << cntl->response_attachment() << ")"
        << " latency=" << cntl->latency_us() << "us";
}

void* sync_call_thread(void* arg) {
    // A Channel represents a communication line to a Server. Notice that
    // Channel is thread-safe and can be shared by all threads in your program.
    brpc::Channel channel;

    // Initialize the channel, NULL means using default options.
    brpc::ChannelOptions options;
    options.protocol = FLAGS_protocol;
    options.connection_type = FLAGS_connection_type;
    options.timeout_ms = FLAGS_timeout_ms/*milliseconds*/;
    options.max_retry = FLAGS_max_retry;
    if (channel.Init(FLAGS_server.c_str(), FLAGS_load_balancer.c_str(), &options) != 0) {
        LOG(ERROR) << "Fail to initialize channel";
        return NULL;
    }

    // Normally, you should not call a Channel directly, but instead construct
    // a stub Service wrapping it. stub can be shared by all threads as well.
    example::EchoService_Stub stub(&channel);

    // Send a request and wait for the response every 1 second.
    int log_id = 0;
    for (int i = 0; i < MSG_NUM; i++) {
        // We will receive response synchronously, safe to put variables
        // on stack.
        example::EchoRequest request;
        example::EchoResponse* response = new example::EchoResponse();
        brpc::Controller* cntl = new brpc::Controller();

        request.set_message("hello world");

        cntl->set_log_id(log_id ++);  // set by user
        // Set attachment which is wired to network directly instead of
        // being serialized into protobuf messages.
        cntl->request_attachment().append(FLAGS_attachment);

        // Because `done'(last parameter) is NULL, this function waits until
        // the response comes back or error occurs(including timedout).
        google::protobuf::Closure* done = brpc::NewCallback(
            &HandleEchoResponse, cntl, response);
        stub.Echo(cntl, &request, response, done);
        // if (!cntl->Failed()) {
            // LOG(INFO) << "Received response from " << cntl.remote_side()
            //     << " to " << cntl.local_side()
            //     << ": " << response.message() << " (attached="
            //     << cntl.response_attachment() << ")"
            //     << " latency=" << cntl.latency_us() << "us";
        // } else {
        //     std::cout << "ERROR" << std::endl;
        //     LOG(WARNING) << cntl.ErrorText();
        // }
        sleep(1);
    }
    while (g_rspNum != THREAD_NUM * MSG_NUM) {
        usleep(100);
    }
    std::cout << "Finish" << std::endl;
    return NULL;
}

int main(int argc, char* argv[]) {
    brpc::FLAGS_max_connection_pool_size = 5;
    brpc::FLAGS_max_connection_multiple_size = 5;
    brpc::FLAGS_gap_threshold_for_multiple_connections = 3;
    // Parse gflags. We recommend you to use gflags as well.
    GFLAGS_NS::ParseCommandLineFlags(&argc, &argv, true);

    // logging::LoggingSettings settings;
    // settings.logging_dest = logging::LOG_TO_NONE;
    // InitLogging(settings);
    std::cout << "Start" << std::endl;

    int ret;
    std::vector<pthread_t> ttid(THREAD_NUM);
    uint64_t startTime = PT_GetTimeUs();
    for (int i = 0; i < THREAD_NUM; i++) {
        if ((ret = pthread_create(&ttid[i], NULL, sync_call_thread, NULL)) != 0) {
            LOG(ERROR) << "Fail to create sending threads";
            return -1;
        }
    }

    for (int i = 0; i < THREAD_NUM; i++) {
        pthread_join(ttid[i], NULL);
    }
    uint64_t endTime = PT_GetTimeUs();
    PtResultOutputPrint(startTime, endTime);

    LOG(INFO) << "EchoClient is going to quit";
    return 0;
}
