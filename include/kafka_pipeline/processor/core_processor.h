// @(#) core_processor.h — ANSI TCAP Stub Processor
//----------------------------------------------------------------------
// PURPOSE
//   Pure ANSI TCAP stub: reads incoming message, reverses addresses,
//   swaps transaction IDs, echoes component data back with the correct
//   ANSI response dialogue type.
//
//   Mapping (ANSI T1.114):
//   ┌──────────────────────────────────────────────────┬───────────────────────────────────────┐
//   │ Incoming tcapDialogue                            │ Reply tcapDialogue                    │
//   ├──────────────────────────────────────────────────┼───────────────────────────────────────┤
//   │ TCAP_ANSI_QUERY_WITH_PERMISSION    (Query  0xE2) │ TCAP_ANSI_RESPONSE          (0xE4)    │
//   │ TCAP_ANSI_QUERY_WITHOUT_PERMISSION (Query  0xE3) │ TCAP_ANSI_RESPONSE          (0xE4)    │
//   │ TCAP_ANSI_CONVERSATION_WITH_PERM   (Conv   0xE6) │ TCAP_ANSI_CONV_WITH_PERM    (0xE6)    │
//   │ TCAP_ANSI_CONVERSATION_WITHOUT_PERM(Conv   0xE7) │ TCAP_ANSI_CONV_WITHOUT_PERM (0xE7)    │
//   │ TCAP_ANSI_RESPONSE                 (Final  0xE4) │ (no reply — dialogue closed)          │
//   │ TCAP_ANSI_ABORT                    (Abort  0xF6) │ (no reply — log and discard)          │
//   │ TCAP_ANSI_UNI                      (Uni    0xE1) │ (no reply — unidirectional)           │
//   └──────────────────────────────────────────────────┴───────────────────────────────────────┘
//
//   Component handling:
//     INVOKE       → RETURN_RESULT (echo param_data back)
//     RETURN_RESULT→ no component (END / close)
//     ABORT/REJECT → no reply
//----------------------------------------------------------------------
#ifndef KAFKA_PIPELINE_PROCESSOR_CORE_PROCESSOR_H_
#define KAFKA_PIPELINE_PROCESSOR_CORE_PROCESSOR_H_

#include "kafka_pipeline/core/dialogue_mode.h"
#include "kafka_pipeline/interfaces/i_message_processor.h"
#include <ctime>
#include <iostream>
#include <nlohmann/json.hpp>
#include <string>

namespace kafka_pipeline {

class CoreProcessor : public IMessageProcessor {
public:
    void set_mode(DialogueMode mode) { mode_ = mode; }
    DialogueMode get_mode() const { return mode_; }

    void process(MessageContext& ctx) override {

        // 1. Parse JSON
        if (!ctx.parse_json()) {
            std::cerr << "[CoreProcessor] Failed to parse JSON — dropping\n";
            ctx.drop("Invalid JSON");
            return;
        }

        auto& j = ctx.json();

        // 2. Read tcapDialogue string
        std::string dlg_type;
        if (j.contains("tcapDialogue")) {
            if (j["tcapDialogue"].is_string())
                dlg_type = j["tcapDialogue"].get<std::string>();
        }

        std::cout << "\n[CoreProcessor] Incoming tcapDialogue: " << dlg_type
                  << "  dialogueId=" << j.value("dialogueId", 0) << "\n";

        // 3. Route by ANSI dialogue type
        if (dlg_type == "TCAP_ANSI_QUERY_WITH_PERMISSION" ||
            dlg_type == "TCAP_ANSI_QUERY_WITHOUT_PERMISSION") {
            handle_ansi_query(j, ctx);

        } else if (dlg_type == "TCAP_ANSI_CONVERSATION_WITH_PERMISSION" ||
                   dlg_type == "TCAP_ANSI_CONVERSATION_WITHOUT_PERMISSION") {
            handle_ansi_conversation(j, ctx, dlg_type);

        } else if (dlg_type == "TCAP_ANSI_RESPONSE") {
            // Final message — dialogue is closed, no reply needed
            handle_ansi_response(j, ctx);

        } else if (dlg_type == "TCAP_ANSI_ABORT") {
            handle_ansi_abort(j, ctx);

        } else if (dlg_type == "TCAP_ANSI_UNI") {
            // Unidirectional — no reply
            std::cout << "  [UNI] Received unidirectional message — no reply\n";
            ctx.drop("ANSI_UNI: no reply");

        } else {
            std::cerr << "[CoreProcessor] Unknown/unsupported tcapDialogue: '"
                      << dlg_type << "' — dropping\n";
            ctx.drop("Unknown ANSI dialogue type");
        }
    }

private:

    // ──────────────────────────────────────────────────────────────────────
    //  Build the common ANSI response skeleton:
    //    - Swaps orig/dest addresses
    //    - Swaps transaction IDs
    //    - Copies routing, ssn, dialogueId, tcUserId, applicationContext
    // ──────────────────────────────────────────────────────────────────────
    nlohmann::json build_base_response(const nlohmann::json& req,
                                       const std::string&    reply_dlg_type) {
        nlohmann::json resp;

        // Routing — must be copied so DynamicKafkaProducer knows where to send
        if (req.contains("routing"))
            resp["routing"] = req["routing"];

        // SSN
        resp["ssn"] = req.value("ssn", 8);

        // Dialogue ID and tcUserId stay the same
        resp["dialogueId"] = req.value("dialogueId", 0);
        resp["tcUserId"]   = req.value("tcUserId", 0);

        // Swap SCCP addresses: orig → dest, dest → orig
        if (req.contains("origAddress"))
            resp["destAddress"] = req["origAddress"];
        if (req.contains("destAddress"))
            resp["origAddress"] = req["destAddress"];

        // Swap transaction IDs
        if (req.contains("transaction")) {
            const auto& tx = req["transaction"];
            resp["transaction"]["origTransIdLen"] = tx.value("destTransIdLen", 4);
            resp["transaction"]["destTransIdLen"] = tx.value("origTransIdLen", 4);
            resp["transaction"]["origTransId"]    = tx.value("destTransId",    0);
            resp["transaction"]["destTransId"]    = tx.value("origTransId",    0);
        }

        // ANSI dialogue type for the reply
        resp["tcapDialogue"] = reply_dlg_type;

        // Application context — echo back if present
        if (req.contains("applicationContext"))
            resp["applicationContext"] = req["applicationContext"];

        // Timestamp
        resp["timestamp"]["seconds"]     = static_cast<int64_t>(std::time(nullptr));
        resp["timestamp"]["nanoseconds"] = 0;

        return resp;
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Echo INVOKE param back as RETURN_RESULT
    //  Copies invokeId and param_data from the incoming invoke component.
    // ──────────────────────────────────────────────────────────────────────
    void attach_return_result(nlohmann::json& resp, const nlohmann::json& req) {
        resp["componentPresent"] = true;

        int invoke_id = 1;
        if (req.contains("tcapComponent"))
            invoke_id = req["tcapComponent"].value("invokeId", 1);

        resp["tcapComponent"]["invokeId"]      = invoke_id;
        resp["tcapComponent"]["lastComponent"] = "TCAP_LAST_COMPONENT";
        resp["tcapComponent"]["componentType"] = "RETURN_RESULT";

        // Echo back the operation
        if (req.contains("tcapComponent") &&
            req["tcapComponent"].contains("invoke") &&
            req["tcapComponent"]["invoke"].contains("operation")) {
            resp["tcapComponent"]["returnResult"]["operation"] =
                req["tcapComponent"]["invoke"]["operation"];
        }

        // Echo back param_data as-is
        if (req.contains("tcapComponent") &&
            req["tcapComponent"].contains("invoke") &&
            req["tcapComponent"]["invoke"].contains("parameter")) {
            resp["tcapComponent"]["returnResult"]["parameter"] =
                req["tcapComponent"]["invoke"]["parameter"];
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Log incoming component details
    // ──────────────────────────────────────────────────────────────────────
    void log_incoming(const nlohmann::json& req, const std::string& label) {
        std::cout << "  [" << label << "] dialogueId : " << req.value("dialogueId", 0) << "\n";
        if (req.contains("origAddress"))
            std::cout << "  [" << label << "] From orig  : PC="
                      << req["origAddress"].value("pointCode", 0)
                      << " GT=" << req["origAddress"].value("digits", "?") << "\n";
        if (req.contains("destAddress"))
            std::cout << "  [" << label << "] To dest    : PC="
                      << req["destAddress"].value("pointCode", 0)
                      << " GT=" << req["destAddress"].value("digits", "?") << "\n";
        if (req.contains("tcapComponent")) {
            const auto& comp = req["tcapComponent"];
            std::cout << "  [" << label << "] InvokeId   : " << comp.value("invokeId", 0) << "\n";
            std::cout << "  [" << label << "] CompType   : "
                      << comp.value("componentType", "?") << "\n";
            if (comp.contains("invoke") && comp["invoke"].contains("operation"))
                std::cout << "  [" << label << "] OpName     : "
                          << comp["invoke"]["operation"].value("operationName", "?") << "\n";
        }
    }

    // ══════════════════════════════════════════════════════════════════════
    //  ANSI QUERY (0xE2 / 0xE3)  — incoming Begin
    //  Reply: TCAP_ANSI_RESPONSE (0xE4) + RETURN_RESULT (echo param)
    // ══════════════════════════════════════════════════════════════════════
    void handle_ansi_query(const nlohmann::json& req, MessageContext& ctx) {
        std::cout << "\n╔══════════════════════════════════════════════╗\n"
                  << "║  ANSI QUERY (Begin) Received                ║\n"
                  << "╚══════════════════════════════════════════════╝\n";
        log_incoming(req, "IN");

        // Only respond if there is an INVOKE component
        if (!req.value("componentPresent", false)) {
            std::cout << "  [INFO] No component in Query — no reply\n";
            ctx.drop("ANSI_QUERY: no component");
            return;
        }

        nlohmann::json resp = build_base_response(req, "TCAP_ANSI_RESPONSE");
        attach_return_result(resp, req);

        std::cout << "  [OUT] Reply: TCAP_ANSI_RESPONSE + RETURN_RESULT (echo param)\n";
        std::cout << "  ─────────────────────────────────────────────\n";
        ctx.set_output(resp.dump());
    }

    // ══════════════════════════════════════════════════════════════════════
    //  ANSI CONVERSATION (0xE6 / 0xE7)  — mid-dialogue
    //  Reply: same conversation type + RETURN_RESULT (echo param)
    // ══════════════════════════════════════════════════════════════════════
    void handle_ansi_conversation(const nlohmann::json& req,
                                  MessageContext&       ctx,
                                  const std::string&    incoming_dlg_type) {
        std::cout << "\n╔══════════════════════════════════════════════╗\n"
                  << "║  ANSI CONVERSATION (Continue) Received      ║\n"
                  << "╚══════════════════════════════════════════════╝\n";
        log_incoming(req, "IN");

        // Reply with the same conversation type (with or without permission)
        nlohmann::json resp = build_base_response(req, incoming_dlg_type);

        if (req.value("componentPresent", false)) {
            std::string comp_type;
            if (req.contains("tcapComponent"))
                comp_type = req["tcapComponent"].value("componentType", "");

            if (comp_type == "INVOKE") {
                attach_return_result(resp, req);
                std::cout << "  [OUT] Reply: " << incoming_dlg_type
                          << " + RETURN_RESULT (echo param)\n";
            } else {
                // For RETURN_RESULT or other types coming in, just echo componentPresent=false
                resp["componentPresent"] = false;
                std::cout << "  [OUT] Reply: " << incoming_dlg_type
                          << " (no component — ack only)\n";
            }
        } else {
            resp["componentPresent"] = false;
            std::cout << "  [OUT] Reply: " << incoming_dlg_type << " (empty ack)\n";
        }

        std::cout << "  ─────────────────────────────────────────────\n";
        ctx.set_output(resp.dump());
    }

    // ══════════════════════════════════════════════════════════════════════
    //  ANSI RESPONSE (0xE4)  — final message, dialogue complete
    //  No reply. Just log the result.
    // ══════════════════════════════════════════════════════════════════════
    void handle_ansi_response(const nlohmann::json& req, MessageContext& ctx) {
        std::cout << "\n╔══════════════════════════════════════════════╗\n"
                  << "║  ANSI RESPONSE (Final) Received             ║\n"
                  << "╚══════════════════════════════════════════════╝\n";
        log_incoming(req, "IN");

        // Log returned parameters if present
        if (req.contains("tcapComponent") &&
            req["tcapComponent"].contains("returnResult") &&
            req["tcapComponent"]["returnResult"].contains("parameter")) {
            std::cout << "  [IN] Returned param: "
                      << req["tcapComponent"]["returnResult"]["parameter"].dump(2) << "\n";
        }

        std::cout << "  [INFO] Dialogue complete — no reply sent\n";
        std::cout << "  ─────────────────────────────────────────────\n";
        ctx.drop("ANSI_RESPONSE: dialogue complete, no reply");
    }

    // ══════════════════════════════════════════════════════════════════════
    //  ANSI ABORT (0xF6)  — abort received
    //  No reply. Log abort reason and discard.
    // ══════════════════════════════════════════════════════════════════════
    void handle_ansi_abort(const nlohmann::json& req, MessageContext& ctx) {
        std::cout << "\n╔══════════════════════════════════════════════╗\n"
                  << "║  ANSI ABORT (0xF6) Received                 ║\n"
                  << "╚══════════════════════════════════════════════╝\n";
        std::cout << "  [IN] dialogueId : " << req.value("dialogueId", 0) << "\n";

        if (req.contains("origAddress"))
            std::cout << "  [IN] From orig  : PC="
                      << req["origAddress"].value("pointCode", 0)
                      << " GT=" << req["origAddress"].value("digits", "?") << "\n";

        // Log abort component details
        if (req.contains("tcapComponent")) {
            const auto& comp = req["tcapComponent"];
            if (comp.contains("abort")) {
                auto& ab = comp["abort"];
                if (ab.contains("abortType"))
                    std::cout << "  [IN] Abort Type : " << ab["abortType"] << "\n";
                if (ab.contains("reason"))
                    std::cout << "  [IN] Abort Reason: " << ab["reason"] << "\n";
            }
            // Flat layout fallback
            if (comp.contains("abortType"))
                std::cout << "  [IN] Abort Type : " << comp["abortType"] << "\n";
        }

        std::cout << "  [INFO] Abort received — dialogue terminated, no reply\n";
        std::cout << "  ─────────────────────────────────────────────\n";
        ctx.drop("ANSI_ABORT: no reply");
    }

    DialogueMode mode_ = DialogueMode::END;
};

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_PROCESSOR_CORE_PROCESSOR_H_
