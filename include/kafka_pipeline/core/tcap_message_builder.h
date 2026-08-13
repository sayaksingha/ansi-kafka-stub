#ifndef KAFKA_PIPELINE_CORE_TCAP_MESSAGE_BUILDER_H_
#define KAFKA_PIPELINE_CORE_TCAP_MESSAGE_BUILDER_H_

#include <string>
#include <ctime>
#include <atomic>
#include <nlohmann/json.hpp>
#include "kafka_pipeline/config/config_loader.h"

namespace kafka_pipeline {

class TcapMessageBuilder {
public:
    static nlohmann::ordered_json build_begin(const BeginMessageConfig& cfg) {
        nlohmann::ordered_json msg;

        int32_t dlg_id = next_dialogue_id_++;

        // 1. routing
        msg["routing"]["stackId"]    = cfg.routing_stack_id;
        msg["routing"]["appId"]      = cfg.routing_app_id;
        msg["routing"]["replyTopic"] = cfg.routing_reply_topic;
        msg["routing"]["partition"]  = cfg.routing_partition;

        // 2. ssn
        msg["ssn"] = cfg.ssn;

        // 3. dialogueId
        msg["dialogueId"] = dlg_id;

        // 4. tcUserId
        msg["tcUserId"] = 0;

        // 5. transaction
        msg["transaction"]["origTransId"] = dlg_id;
        msg["transaction"]["destTransId"] = 0;

        // 6. destAddress
        msg["destAddress"]["addressIndicator"] = cfg.dest_address.address_indicator;
        msg["destAddress"]["subsystemNumber"]  = cfg.dest_address.subsystem_number;
        msg["destAddress"]["pointCode"]        = cfg.dest_address.point_code;
        msg["destAddress"]["natureOfAddress"]  = cfg.dest_address.nature_of_address;
        msg["destAddress"]["translationType"]  = cfg.dest_address.translation_type;
        msg["destAddress"]["numberingPlan"]    = cfg.dest_address.numbering_plan;
        msg["destAddress"]["encodingScheme"]   = cfg.dest_address.encoding_scheme;
        msg["destAddress"]["numberOfDigits"]   = static_cast<int>(cfg.dest_address.digits.size());
        msg["destAddress"]["digits"]           = cfg.dest_address.digits;

        // 7. origAddress
        msg["origAddress"]["addressIndicator"] = cfg.orig_address.address_indicator;
        msg["origAddress"]["subsystemNumber"]  = cfg.orig_address.subsystem_number;
        msg["origAddress"]["pointCode"]        = cfg.orig_address.point_code;
        msg["origAddress"]["natureOfAddress"]  = cfg.orig_address.nature_of_address;
        msg["origAddress"]["translationType"]  = cfg.orig_address.translation_type;
        msg["origAddress"]["numberingPlan"]    = cfg.orig_address.numbering_plan;
        msg["origAddress"]["encodingScheme"]   = cfg.orig_address.encoding_scheme;
        msg["origAddress"]["numberOfDigits"]   = static_cast<int>(cfg.orig_address.digits.size());
        msg["origAddress"]["digits"]           = cfg.orig_address.digits;

        // 8. applicationContext
        msg["applicationContext"] = cfg.application_context;

        // 9. userInformation
        msg["userInformation"] = "";

        // 10. tcapDialogue — ANSI: Query With Permission (0xE2)
        msg["tcapDialogue"] = "TCAP_ANSI_QUERY_WITH_PERMISSION";

        // 11. componentPresent
        msg["componentPresent"] = true;

        // 12. tcapComponent
        msg["tcapComponent"]["invokeId"]      = 1;
        msg["tcapComponent"]["lastComponent"] = "TCAP_LAST_COMPONENT";
        msg["tcapComponent"]["componentType"] = "INVOKE";

        // invoke
        msg["tcapComponent"]["invoke"]["timeout"]                                      = cfg.operation_timeout;
        msg["tcapComponent"]["invoke"]["operation"]["operationFamily"]                 = cfg.operation_family;
        msg["tcapComponent"]["invoke"]["operation"]["operationCode"]                   = cfg.operation_code;
        msg["tcapComponent"]["invoke"]["operation"]["operationName"]                   = cfg.operation_name;
        msg["tcapComponent"]["invoke"]["operation"]["globalValueLength"]               = 0;
        msg["tcapComponent"]["invoke"]["operation"]["globalValue_hex"]                 = "";
        msg["tcapComponent"]["invoke"]["linkedId"]                                     = 0;
        msg["tcapComponent"]["invoke"]["parameter"]                         = "f2 26 9f 69 00 9f 74 00 9f 81 00 01 0e 89 04 fe 3a 2f e5 88 05 16 19 32 04 00 9f 81 41 01 01 9f 81 43 05 22 22 22 22 22";

        // // returnResult
        // msg["tcapComponent"]["returnResult"]["lastIndicator"]                          = "TCAP_LAST_INDICATOR";
        // msg["tcapComponent"]["returnResult"]["operation"]["operationFamily"]            = 0;
        // msg["tcapComponent"]["returnResult"]["operation"]["operationCode"]              = 0;
        // msg["tcapComponent"]["returnResult"]["operation"]["operationName"]              = "";
        // msg["tcapComponent"]["returnResult"]["operation"]["globalValueLength"]          = 0;
        // msg["tcapComponent"]["returnResult"]["operation"]["globalValue_hex"]            = "";
        // msg["tcapComponent"]["returnResult"]["parameter"]["raw_hex"]                    = "";
        // msg["tcapComponent"]["returnResult"]["parameter"]["decoded"]                    = nlohmann::ordered_json::object();

        // // returnError
        // msg["tcapComponent"]["returnError"]["errorCode"]["errorType"]                  = 0;
        // msg["tcapComponent"]["returnError"]["errorCode"]["errorCodeData"]["raw_hex"]   = "";
        // msg["tcapComponent"]["returnError"]["parameter"]                               = "";

        // // reject
        // msg["tcapComponent"]["reject"]["rejectType"]                                   = "LOCAL_TCAP";
        // msg["tcapComponent"]["reject"]["problem"]["problemCodeType"]                   = 0;
        // msg["tcapComponent"]["reject"]["problem"]["problemCode"]                       = 0;

        // // abort
        // msg["tcapComponent"]["abort"]["abortType"]                                     = "TCAP_USER_ABORT";
        // msg["tcapComponent"]["abort"]["reason"]                                        = "";

        // 13. timestamp
        msg["timestamp"]["seconds"]     = 0;
        msg["timestamp"]["nanoseconds"] = 0;

        return msg;
    }

    static int32_t current_dialogue_id() {
        return next_dialogue_id_.load();
    }

    static void reset_dialogue_id(int32_t start = 1) {
        next_dialogue_id_.store(start);
    }

private:
    static inline std::atomic<int32_t> next_dialogue_id_{1};
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_TCAP_MESSAGE_BUILDER_H_
