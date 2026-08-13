#ifndef KAFKA_PIPELINE_KAFKA_KAFKA_PRODUCER_H_
#define KAFKA_PIPELINE_KAFKA_KAFKA_PRODUCER_H_

#include <string>
#include <memory>
#include "kafka_pipeline/interfaces/i_producer.h"
#include "kafka_pipeline/config/config_loader.h"

// Forward declare librdkafka types
namespace RdKafka {
    class Producer;
    class Conf;
    class Topic;
}

namespace kafka_pipeline {

/// Concrete IProducer implementation using librdkafka.
/// Produces messages to a configured Kafka topic.
class KafkaProducer : public IProducer {
public:
    /// Construct from ProducerConfig (parsed from INI).
    explicit KafkaProducer(const ProducerConfig& config);
    ~KafkaProducer() override;

    // Non-copyable, non-movable
    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    bool produce(const std::string& message) override;
    std::string get_name() const override;
    std::string get_topic() const override;
    void flush(int timeout_ms = 5000) override;

    /// Initialize the producer (creates librdkafka instance).
    /// Called automatically on first produce() if not called explicitly.
    void initialize();

private:
    ProducerConfig config_;
    std::unique_ptr<RdKafka::Producer> producer_;
    bool initialized_ = false;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_KAFKA_KAFKA_PRODUCER_H_
