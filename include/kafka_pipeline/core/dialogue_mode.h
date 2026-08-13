#ifndef KAFKA_PIPELINE_CORE_DIALOGUE_MODE_H_
#define KAFKA_PIPELINE_CORE_DIALOGUE_MODE_H_

#include <string>
#include <iostream>
#include <stdexcept>

namespace kafka_pipeline {

/// Represents the TCAP dialogue mode the stub operates in (ANSI T1.114).
///   BEGIN      — proactive: stub initiates TCAP_ANSI_QUERY_WITH_PERMISSION
///   CONTINUE   — reactive: consume incoming msg, reply with TCAP_ANSI_CONVERSATION_WITH_PERMISSION
///   END        — reactive: consume incoming msg, reply with TCAP_ANSI_RESPONSE
///   LOAD_BEGIN — continuous: send TCAP_ANSI_QUERY_WITH_PERMISSION at configured TPS
enum class DialogueMode {
    BEGIN,
    CONTINUE,
    END,
    LOAD_BEGIN
};

/// Convert DialogueMode to its ANSI TCAP dialogue type string (T1.114).
inline std::string to_tcap_string(DialogueMode mode) {
    switch (mode) {
        case DialogueMode::BEGIN:      return "TCAP_ANSI_QUERY_WITH_PERMISSION";
        case DialogueMode::CONTINUE:   return "TCAP_ANSI_CONVERSATION_WITH_PERMISSION";
        case DialogueMode::END:        return "TCAP_ANSI_RESPONSE";
        case DialogueMode::LOAD_BEGIN: return "TCAP_ANSI_QUERY_WITH_PERMISSION";
    }
    return "TCAP_ANSI_RESPONSE";
}

/// Convert DialogueMode to a short display name.
inline std::string to_string(DialogueMode mode) {
    switch (mode) {
        case DialogueMode::BEGIN:      return "begin";
        case DialogueMode::CONTINUE:   return "continue";
        case DialogueMode::END:        return "end";
        case DialogueMode::LOAD_BEGIN: return "load_begin";
    }
    return "end";
}

/// Parse a string to DialogueMode. Throws on invalid input.
inline DialogueMode dialogue_mode_from_string(const std::string& s) {
    if (s == "begin"      || s == "BEGIN"      || s == "1") return DialogueMode::BEGIN;
    if (s == "continue"   || s == "CONTINUE"   || s == "2") return DialogueMode::CONTINUE;
    if (s == "end"        || s == "END"        || s == "3") return DialogueMode::END;
    if (s == "load_begin" || s == "LOAD_BEGIN" || s == "4") return DialogueMode::LOAD_BEGIN;
    throw std::invalid_argument("Invalid dialogue mode: '" + s + "'");
}

/// Display interactive menu and return the user's choice.
inline DialogueMode prompt_dialogue_mode(const std::string& default_mode = "begin") {
    std::cout << "\n"
              << "╔══════════════════════════════════════════════╗\n"
              << "║  SS7 ANSI Stub — Select Dialogue Mode       ║\n"
              << "╠══════════════════════════════════════════════╣\n"
              << "║  1) BEGIN       — Send ANSI_QUERY (0xE2)    ║\n"
              << "║  2) CONTINUE    — Reply ANSI_CONV  (0xE6)   ║\n"
              << "║  3) END         — Reply ANSI_RESP  (0xE4)   ║\n"
              << "║  4) LOAD_BEGIN  — Load  ANSI_QUERY (0xE2)   ║\n"
              << "╠══════════════════════════════════════════════╣\n"
              << "║  Default: " << default_mode
              << std::string(34 - default_mode.size(), ' ') << "║\n"
              << "╚══════════════════════════════════════════════╝\n"
              << "Enter choice [1/2/3/4] (or press Enter for default): ";

    std::string input;
    std::getline(std::cin, input);

    // Trim whitespace
    while (!input.empty() && (input.back() == ' ' || input.back() == '\r' || input.back() == '\n'))
        input.pop_back();

    if (input.empty()) {
        auto mode = dialogue_mode_from_string(default_mode);
        std::cout << "[Mode] Using default: " << to_string(mode) << "\n";
        return mode;
    }

    try {
        auto mode = dialogue_mode_from_string(input);
        std::cout << "[Mode] Selected: " << to_string(mode) << "\n";
        return mode;
    } catch (const std::invalid_argument&) {
        std::cerr << "[Mode] Invalid input '" << input
                  << "' — falling back to default: " << default_mode << "\n";
        return dialogue_mode_from_string(default_mode);
    }
}

}  // namespace kafka_pipeline

#endif  // KAFKA_PIPELINE_CORE_DIALOGUE_MODE_H_

