#ifndef KAFKA_PIPELINE_PROCESSOR_VALIDATION_PROCESSOR_DECORATOR_H_
#define KAFKA_PIPELINE_PROCESSOR_VALIDATION_PROCESSOR_DECORATOR_H_

#include <iostream>
#include "kafka_pipeline/processor/processor_decorator.h"

namespace kafka_pipeline {

/// Validates that the raw message is valid JSON.
/// If parsing fails, drops the message and does NOT call inner processor.
/// If parsing succeeds, populates ctx.json() and delegates to inner.
class ValidationProcessorDecorator : public ProcessorDecorator {
public:
    using ProcessorDecorator::ProcessorDecorator;

    void process(MessageContext& ctx) override {
        // Attempt JSON parsing
        if (!ctx.parse_json()) {
            std::cerr << "[Processor:VALIDATE] Invalid JSON — dropping message"
                      << " offset=" << ctx.offset()
                      << " preview=\"" << ctx.raw_message().substr(0, 80) << "...\""
                      << "\n";
            ctx.drop("Invalid JSON payload");
            return;  // Do NOT call inner — message is dead
        }

        // Validate required fields for SS7/TCAP messages
        const auto& j = ctx.json();
        if (!j.contains("routing") || !j.contains("tcapDialogue")) {
            std::cerr << "[Processor:VALIDATE] Missing required fields"
                      << " (routing, tcapDialogue)"
                      << " offset=" << ctx.offset()
                      << "\n";
            ctx.drop("Missing required fields: routing or tcapDialogue");
            return;
        }

        // Validation passed — delegate to inner processor
        inner_->process(ctx);
    }
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PROCESSOR_VALIDATION_PROCESSOR_DECORATOR_H_
