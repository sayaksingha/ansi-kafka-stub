#ifndef KAFKA_PIPELINE_INTERFACES_I_PUBLISH_STRATEGY_H_
#define KAFKA_PIPELINE_INTERFACES_I_PUBLISH_STRATEGY_H_

#include <string>
#include <vector>
#include "kafka_pipeline/core/publish_action.h"
#include "kafka_pipeline/core/message_context.h"

namespace kafka_pipeline {

/// Interface for publish/routing strategies.
/// Determines which producer(s) receive the processed message
/// and what payload each gets.
///
/// Implementations:
///   - SinglePublishStrategy:    always one target
///   - BroadcastPublishStrategy: all targets, same message
///   - RuleBasedPublishStrategy: predicate-driven target selection
class IPublishStrategy {
public:
    virtual ~IPublishStrategy() = default;

    /// Get the strategy name (for logging/debugging).
    virtual std::string get_name() const = 0;

    /// Resolve which producers should receive this message.
    /// @param ctx The processed message context.
    /// @return List of PublishActions (producer_name + message pairs).
    ///         May return 0 (skip), 1 (single), or N (multi) actions.
    virtual std::vector<PublishAction> resolve(const MessageContext& ctx) = 0;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_INTERFACES_I_PUBLISH_STRATEGY_H_
