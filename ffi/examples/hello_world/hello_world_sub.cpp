/**
 * int2DDS FFI Hello World Subscriber Example (C++)
 *
 * Uses the C++ header that int2dds-idl --cpp generates from idl/input/HelloWorld.idl.
 */

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

#define INT2DDS_CDR_STATIC
#include "hello_world.hpp"

namespace {

volatile std::sig_atomic_t g_stop = 0;
void handle_sigint(int) { g_stop = 1; }

const char* const kTopicName = "hello_world_topic";

// Deletes whatever was created, in reverse order, on every exit path.
struct Entities {
    Int2DdsParticipantFactory* factory = nullptr;
    Int2DdsParticipant* participant = nullptr;
    Int2DdsSubscriber* subscriber = nullptr;
    Int2DdsTopic* topic = nullptr;
    Int2DdsDataReaderQos* qos = nullptr;
    Int2DdsDataReader* reader = nullptr;

    ~Entities() {
        if (reader) int2dds_delete_datareader(reader);
        if (qos) int2dds_datareader_qos_destroy(qos);
        if (topic) int2dds_delete_topic(topic);
        if (subscriber) int2dds_delete_subscriber(subscriber);
        if (participant) int2dds_delete_participant(participant);
        if (factory) int2dds_domain_participant_factory_finalize(factory);
    }
};

bool check(Int2DdsRet ret, const char* what) {
    if (ret != INT2DDS_RET_OK) {
        std::fprintf(stderr, "Failed to %s: %d\n", what, static_cast<int>(ret));
        return false;
    }
    return true;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::signal(SIGINT, handle_sigint);
    std::setvbuf(stdout, nullptr, _IONBF, 0);

    int32_t domain_id = 0;
    bool reliable = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--reliable") == 0) {
            reliable = true;
        } else if ((std::strcmp(argv[i], "--domain") == 0 || std::strcmp(argv[i], "-d") == 0) && i + 1 < argc) {
            domain_id = std::atoi(argv[++i]);
        }
    }

    Entities e;
    if (!check(int2dds_domain_participant_factory_get_instance(&e.factory), "get participant factory") ||
        !check(int2dds_create_participant(e.factory, domain_id, nullptr, &e.participant), "create participant") ||
        !check(int2dds_create_subscriber(e.participant, nullptr, &e.subscriber), "create subscriber") ||
        !check(int2dds::TopicTraits<HelloWorld>::create_topic(e.participant, kTopicName, nullptr, &e.topic),
               "create topic") ||
        !check(int2dds_datareader_qos_create_default(&e.qos), "create QoS") ||
        !check(reliable ? int2dds_datareader_qos_set_reliability(e.qos, INT2DDS_QOS_RELIABILITY_RELIABLE, 100000000)
                        : int2dds_datareader_qos_set_reliability(e.qos, INT2DDS_QOS_RELIABILITY_BEST_EFFORT, 0),
               "set reliability") ||
        !check(int2dds_create_datareader(e.subscriber, e.topic, e.qos, nullptr, 0, &e.reader), "create datareader")) {
        return 1;
    }

    std::printf("[subscriber INFO] domain_id: %d, topic: %s\n", domain_id, kTopicName);

    uint8_t buffer[4096];
    int received = 0;
    while (!g_stop) {
        uintptr_t size = 0;
        bool valid = false;
        Int2DdsRet ret = int2dds_datareader_take_serialized(e.reader, buffer, sizeof buffer, &size, &valid);
        if (ret == INT2DDS_RET_OK && valid) {
            HelloWorld sample;
            if (deserialize_cdr(buffer, size, sample)) {
                std::printf("Read sample: HelloWorld { index: %u, message: \"%s\" }\n", sample.index(),
                            sample.message().c_str());
                ++received;
            } else {
                std::fprintf(stderr, "Deserialization failed\n");
            }
        } else if (ret == INT2DDS_RET_NO_DATA || ret == INT2DDS_RET_OK) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        } else {
            check(ret, "take sample");
            return 1;
        }
    }

    std::printf("\nSubscriber finished. Received %d messages.\n", received);
    return 0;
}
