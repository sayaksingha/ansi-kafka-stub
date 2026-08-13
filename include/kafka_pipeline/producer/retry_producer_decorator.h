#ifndef KAFKA_PIPELINE_PRODUCER_RETRY_PRODUCER_DECORATOR_H_
#define KAFKA_PIPELINE_PRODUCER_RETRY_PRODUCER_DECORATOR_H_

#include <iostream>
#include <thread>
#include <chrono>
#include "kafka_pipeline/producer/producer_decorator.h"

namespace kafka_pipeline {

/// Retries failed produce() calls with exponential backoff.
/// Wraps any IProducer and adds automatic retry behavior.
class RetryProducerDecorator : public ProducerDecorator {
public:
    RetryProducerDecorator(std::unique_ptr<IProducer> inner,
                           int max_retries = 3,
                           int backoff_ms = 100)
        : ProducerDecorator(std::move(inner))
        , max_retries_(max_retries)
        , backoff_ms_(backoff_ms) {}

    bool produce(const std::string& message) override {
        for (int attempt = 1; attempt <= max_retries_; ++attempt) {
            if (inner_->produce(message)) {
                return true;  // Success
            }

            std::cerr << "[Producer:RETRY] Attempt " << attempt << "/" << max_retries_
                      << " failed for producer \"" << get_name() << "\""
                      << " topic=" << get_topic()
                      << " — retrying in " << (backoff_ms_ * attempt) << "ms"
                      << "\n";

            if (attempt < max_retries_) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(backoff_ms_ * attempt));
            }
        }

        std::cerr << "[Producer:RETRY] All " << max_retries_
                  << " retries exhausted for producer \"" << get_name() << "\"\n";
        return false;
    }

private:
    int max_retries_;
    int backoff_ms_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PRODUCER_RETRY_PRODUCER_DECORATOR_H_
