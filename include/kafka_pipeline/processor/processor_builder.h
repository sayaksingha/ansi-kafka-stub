#ifndef KAFKA_PIPELINE_PROCESSOR_PROCESSOR_BUILDER_H_
#define KAFKA_PIPELINE_PROCESSOR_PROCESSOR_BUILDER_H_

#include <memory>
#include "kafka_pipeline/interfaces/i_message_processor.h"
#include "kafka_pipeline/processor/core_processor.h"
#include "kafka_pipeline/processor/validation_processor_decorator.h"

namespace kafka_pipeline {

/// Fluent builder for assembling a processor decorator chain.
///
/// Usage:
///   auto processor = ProcessorBuilder()
///       .with_validation()
///       .build();
///
/// Add your own decorators later with .with<YourDecorator>()
class ProcessorBuilder {
public:
    /// Start with CoreProcessor as the innermost processor.
    ProcessorBuilder()
        : processor_(std::make_unique<CoreProcessor>()) {}

    /// Start with a custom core processor.
    explicit ProcessorBuilder(std::unique_ptr<IMessageProcessor> core)
        : processor_(std::move(core)) {}

    /// Add JSON validation (drops invalid messages).
    ProcessorBuilder& with_validation() {
        processor_ = std::make_unique<ValidationProcessorDecorator>(
            std::move(processor_));
        return *this;
    }

    /// Add any custom decorator you create later.
    /// Usage: .with<MyDecorator>(arg1, arg2)
    template <typename DecoratorT, typename... Args>
    ProcessorBuilder& with(Args&&... args) {
        processor_ = std::make_unique<DecoratorT>(
            std::move(processor_), std::forward<Args>(args)...);
        return *this;
    }

    /// Build and return the assembled processor chain.
    std::unique_ptr<IMessageProcessor> build() {
        return std::move(processor_);
    }

private:
    std::unique_ptr<IMessageProcessor> processor_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PROCESSOR_PROCESSOR_BUILDER_H_
