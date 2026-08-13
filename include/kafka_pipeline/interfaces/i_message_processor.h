#ifndef KAFKA_PIPELINE_INTERFACES_I_MESSAGE_PROCESSOR_H_
#define KAFKA_PIPELINE_INTERFACES_I_MESSAGE_PROCESSOR_H_

#include "kafka_pipeline/core/message_context.h"

namespace kafka_pipeline {

/// Interface for message processing.
/// Implemented by CoreProcessor (your logic) and all processor decorators.
/// Each decorator wraps another IMessageProcessor, adding behavior.
class IMessageProcessor {
public:
    virtual ~IMessageProcessor() = default;

    /// Process the message context in place.
    /// Decorators may transform, validate, enrich, filter, or drop the message.
    /// @param ctx The message context to process — mutable.
    virtual void process(MessageContext& ctx) = 0;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_INTERFACES_I_MESSAGE_PROCESSOR_H_
