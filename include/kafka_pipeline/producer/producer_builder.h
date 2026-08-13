#ifndef KAFKA_PIPELINE_PRODUCER_PRODUCER_BUILDER_H_
#define KAFKA_PIPELINE_PRODUCER_PRODUCER_BUILDER_H_

#include <memory>
#include "kafka_pipeline/interfaces/i_producer.h"
#include "kafka_pipeline/producer/retry_producer_decorator.h"

namespace kafka_pipeline {

/// Fluent builder for assembling a producer decorator chain.
///
/// Usage:
///   auto producer = ProducerBuilder(std::make_unique<KafkaProducer>(config))
///       .with_retry(3, 100)
///       .build();
///
/// Add your own decorators later with .with<YourDecorator>(args)
class ProducerBuilder {
public:
    /// Start with an existing IProducer as the core.
    explicit ProducerBuilder(std::unique_ptr<IProducer> core)
        : producer_(std::move(core)) {}

    /// Add retry with max attempts and backoff.
    ProducerBuilder& with_retry(int max_retries = 3, int backoff_ms = 100) {
        producer_ = std::make_unique<RetryProducerDecorator>(
            std::move(producer_), max_retries, backoff_ms);
        return *this;
    }

    /// Add any custom producer decorator you create later.
    template <typename DecoratorT, typename... Args>
    ProducerBuilder& with(Args&&... args) {
        producer_ = std::make_unique<DecoratorT>(
            std::move(producer_), std::forward<Args>(args)...);
        return *this;
    }

    /// Build and return the assembled producer chain.
    std::unique_ptr<IProducer> build() {
        return std::move(producer_);
    }

private:
    std::unique_ptr<IProducer> producer_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PRODUCER_PRODUCER_BUILDER_H_
