#ifndef KAFKA_PIPELINE_PRODUCER_PRODUCER_DECORATOR_H_
#define KAFKA_PIPELINE_PRODUCER_PRODUCER_DECORATOR_H_

#include <memory>
#include "kafka_pipeline/interfaces/i_producer.h"

namespace kafka_pipeline {

/// Abstract base class for all producer decorators.
/// Wraps an inner IProducer and delegates get_name(), get_topic(), flush()
/// by default. Subclasses override produce() to add behavior.
class ProducerDecorator : public IProducer {
protected:
    std::unique_ptr<IProducer> inner_;

public:
    explicit ProducerDecorator(std::unique_ptr<IProducer> inner)
        : inner_(std::move(inner)) {}

    ~ProducerDecorator() override = default;

    // Delegate identity and lifecycle to inner
    std::string get_name() const override { return inner_->get_name(); }
    std::string get_topic() const override { return inner_->get_topic(); }
    void flush(int timeout_ms) override { inner_->flush(timeout_ms); }
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PRODUCER_PRODUCER_DECORATOR_H_
