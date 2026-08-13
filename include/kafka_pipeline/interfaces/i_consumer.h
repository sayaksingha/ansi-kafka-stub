#ifndef KAFKA_PIPELINE_INTERFACES_I_CONSUMER_H_
#define KAFKA_PIPELINE_INTERFACES_I_CONSUMER_H_

#include "kafka_pipeline/core/message_context.h"

namespace kafka_pipeline {

/// Interface for message consumers.
/// Abstracts the source of messages — could be Kafka, RabbitMQ, file, etc.
class IConsumer {
public:
    virtual ~IConsumer() = default;

    /// Initialize and start the consumer (subscribe to topic, etc.).
    virtual void start() = 0;

    /// Stop consuming and release resources.
    virtual void stop() = 0;

    /// Attempt to consume a single message.
    /// @param ctx Output — populated with raw message and metadata on success.
    /// @param timeout_ms Maximum time to wait for a message.
    /// @return true if a message was consumed, false on timeout/error.
    virtual bool consume(MessageContext& ctx, int timeout_ms = 1000) = 0;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_INTERFACES_I_CONSUMER_H_
