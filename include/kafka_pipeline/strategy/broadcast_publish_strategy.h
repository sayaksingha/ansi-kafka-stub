#ifndef KAFKA_PIPELINE_STRATEGY_BROADCAST_PUBLISH_STRATEGY_H_
#define KAFKA_PIPELINE_STRATEGY_BROADCAST_PUBLISH_STRATEGY_H_

#include <vector>
#include <string>
#include "kafka_pipeline/interfaces/i_publish_strategy.h"

namespace kafka_pipeline {

/// Routes every message to ALL registered producers.
/// Each producer gets the same output message.
class BroadcastPublishStrategy : public IPublishStrategy {
public:
    /// @param producer_names List of all registered producer names.
    explicit BroadcastPublishStrategy(std::vector<std::string> producer_names)
        : producer_names_(std::move(producer_names)) {}

    std::string get_name() const override { return "broadcast"; }

    std::vector<PublishAction> resolve(const MessageContext& ctx) override {
        std::vector<PublishAction> actions;
        actions.reserve(producer_names_.size());

        for (const auto& name : producer_names_) {
            actions.push_back({ name, ctx.output_message() });
        }

        return actions;
    }

private:
    std::vector<std::string> producer_names_;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_STRATEGY_BROADCAST_PUBLISH_STRATEGY_H_
