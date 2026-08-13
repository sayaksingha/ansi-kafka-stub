#ifndef KAFKA_PIPELINE_KAFKA_DYNAMIC_KAFKA_PRODUCER_H_
#define KAFKA_PIPELINE_KAFKA_DYNAMIC_KAFKA_PRODUCER_H_

#include <string>
#include <memory>
#include <map>

// Forward declare librdkafka types
namespace RdKafka {
    class Producer;
    class Conf;
}

namespace kafka_pipeline {

/// A Kafka producer that can send to ANY topic at runtime.
/// Used in END/CONTINUE modes where the target topic comes from
/// the incoming message's routing.replyTopic field.
///
/// Internally uses a single RdKafka::Producer instance but
/// specifies the topic per-message on each produce() call.
class DynamicKafkaProducer {
public:
    /// @param bootstrap_servers Kafka broker addresses.
    explicit DynamicKafkaProducer(const std::string& bootstrap_servers);
    ~DynamicKafkaProducer();

    // Non-copyable
    DynamicKafkaProducer(const DynamicKafkaProducer&) = delete;
    DynamicKafkaProducer& operator=(const DynamicKafkaProducer&) = delete;

    /// Produce a message to the specified topic (resolved at runtime).
    /// @param topic  Target topic name (e.g. from routing.replyTopic).
    /// @param message Payload to send.
    /// @return true on success.
    bool produce(const std::string& topic, const std::string& message);

    /// Flush all buffered messages.
    void flush(int timeout_ms = 5000);

    /// Check if the producer has been initialized.
    bool is_initialized() const { return initialized_; }

private:
    void initialize();

    std::string bootstrap_servers_;
    std::unique_ptr<RdKafka::Producer> producer_;
    bool initialized_ = false;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_KAFKA_DYNAMIC_KAFKA_PRODUCER_H_
