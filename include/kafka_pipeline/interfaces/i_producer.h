#ifndef KAFKA_PIPELINE_INTERFACES_I_PRODUCER_H_
#define KAFKA_PIPELINE_INTERFACES_I_PRODUCER_H_

#include <string>

namespace kafka_pipeline {

/// Interface for message producers.
/// Abstracts the destination — could be Kafka, HTTP, file, etc.
class IProducer {
public:
    virtual ~IProducer() = default;

    /// Produce a message to the configured destination.
    /// @param message The payload to send.
    /// @return true on success, false on failure.
    virtual bool produce(const std::string& message) = 0;

    /// Get the logical name of this producer (e.g., "reply", "audit").
    virtual std::string get_name() const = 0;

    /// Get the target topic/destination.
    virtual std::string get_topic() const = 0;

    /// Flush any buffered messages, waiting up to timeout_ms.
    virtual void flush(int timeout_ms = 5000) = 0;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_INTERFACES_I_PRODUCER_H_
