#ifndef KAFKA_PIPELINE_KAFKA_KAFKA_CONSUMER_H_
#define KAFKA_PIPELINE_KAFKA_KAFKA_CONSUMER_H_

#include <string>
#include <memory>
#include "kafka_pipeline/interfaces/i_consumer.h"
#include "kafka_pipeline/config/config_loader.h"

// Forward declare librdkafka types
namespace RdKafka {
    class KafkaConsumer;
    class Conf;
}

namespace kafka_pipeline {

/// Concrete IConsumer implementation using librdkafka.
/// Subscribes to a single topic and polls messages.
class KafkaConsumer : public IConsumer {
public:
    /// Construct from ConsumerConfig (parsed from INI).
    explicit KafkaConsumer(const ConsumerConfig& config);
    ~KafkaConsumer() override;

    // Non-copyable, non-movable (owns librdkafka resources)
    KafkaConsumer(const KafkaConsumer&) = delete;
    KafkaConsumer& operator=(const KafkaConsumer&) = delete;

    void start() override;
    void stop() override;
    bool consume(MessageContext& ctx, int timeout_ms = 1000) override;

private:
    /// Create the topic via Admin API if it doesn't already exist.
    void ensure_topic_exists();

    ConsumerConfig config_;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
    bool running_ = false;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_KAFKA_KAFKA_CONSUMER_H_

