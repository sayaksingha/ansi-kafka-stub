#ifndef KAFKA_PIPELINE_PROCESSOR_PROCESSOR_DECORATOR_H_
#define KAFKA_PIPELINE_PROCESSOR_PROCESSOR_DECORATOR_H_

#include <memory>
#include "kafka_pipeline/interfaces/i_message_processor.h"

namespace kafka_pipeline {

/// Abstract base class for all processor decorators.
/// Each decorator wraps another IMessageProcessor (the "inner" processor)
/// and adds behavior before/after calling inner_->process().
class ProcessorDecorator : public IMessageProcessor {
protected:
    std::unique_ptr<IMessageProcessor> inner_;

public:
    explicit ProcessorDecorator(std::unique_ptr<IMessageProcessor> inner)
        : inner_(std::move(inner)) {}

    ~ProcessorDecorator() override = default;

    /// Returns the inner processor (for traversing the decorator chain).
    IMessageProcessor* get_inner() const { return inner_.get(); }
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PROCESSOR_PROCESSOR_DECORATOR_H_

