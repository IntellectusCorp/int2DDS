/**
 * int2DDS FFI Hello World Publisher Example (C++)
 *
 * Uses the C++ header that int2dds-idl --cpp generates from idl/input/HelloWorld.idl.
 */

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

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
    Int2DdsPublisher* publisher = nullptr;
    Int2DdsTopic* topic = nullptr;
    Int2DdsDataWriterQos* qos = nullptr;
    Int2DdsDataWriter* writer = nullptr;

    ~Entities() {
        if (writer) int2dds_delete_datawriter(writer);
        if (qos) int2dds_datawriter_qos_destroy(qos);
        if (topic) int2dds_delete_topic(topic);
        if (publisher) int2dds_delete_publisher(publisher);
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
        !check(int2dds_create_publisher(e.participant, nullptr, &e.publisher), "create publisher") ||
        !check(int2dds::TopicTraits<HelloWorld>::create_topic(e.participant, kTopicName, nullptr, &e.topic),
               "create topic") ||
        !check(int2dds_datawriter_qos_create_default(&e.qos), "create QoS") ||
        !check(reliable ? int2dds_datawriter_qos_set_reliability(e.qos, INT2DDS_QOS_RELIABILITY_RELIABLE, 100000000)
                        : int2dds_datawriter_qos_set_reliability(e.qos, INT2DDS_QOS_RELIABILITY_BEST_EFFORT, 0),
               "set reliability") ||
        !check(int2dds_create_datawriter(e.publisher, e.topic, e.qos, nullptr, 0, &e.writer), "create datawriter")) {
        return 1;
    }

    std::printf("[publisher INFO] domain_id: %d, topic: %s\n", domain_id, kTopicName);

    Int2DdsPublicationMatchedStatus matched{};
    while (!g_stop) {
        if (!check(int2dds_datawriter_get_publication_matched_status(e.writer, &matched),
                   "get publication matched status")) {
            return 1;
        }
        if (matched.current_count > 0) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (g_stop) return 0;
    std::printf("Subscriber matched!\n");

    HelloWorld sample;
    sample.message("[C++]HelloWorld_d" + std::to_string(domain_id));
    std::vector<uint8_t> bytes;
    for (uint32_t index = 1; !g_stop; ++index) {
        sample.index(index);
        // The XCDR version follows the writer's effective DataRepresentation QoS.
        if (!serialize_for(e.writer, sample, bytes)) {
            std::fprintf(stderr, "Serialization failed\n");
        } else if (check(int2dds_datawriter_write_serialized(e.writer, bytes.data(), bytes.size()), "write")) {
            std::printf("Published HelloWorld { index: %u, message: \"%s\" }\n", index, sample.message().c_str());
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::printf("\nPublisher finished.\n");
    return 0;
}
