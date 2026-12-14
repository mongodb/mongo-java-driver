/*
 * Copyright 2008-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.mongodb.internal.connection;

import com.mongodb.internal.EnvironmentProvider;
import com.mongodb.lang.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * Detects an agentic client (AI coding assistant) driving this process
 *
 * @see <a href="https://github.com/mongodb/specifications/blob/master/source/mongodb-handshake/handshake.md">Handshake specification</a>
 */
final class AgentEnvironment {
    private static final int MAX_AGENT_VALUE_BYTES = 64;
    private static final String GENERIC_AGENT_ENV_VAR = "AI_AGENT";
    private static final String GENERIC_AGENT_NAME = "ai_agent";

    /**
     * Known agents in evaluation order: {environment variable, reported name}. The first populated variable wins.
     * Only the specification may extend this list.
     */
    private static final String[][] KNOWN_AGENTS = {
            {"CLAUDECODE", "claude_code"},
            {"CLAUDE_CODE_ENTRYPOINT", "claude_code"},
            {"CURSOR_AGENT", "cursor"},
            {"CODEX_SANDBOX", "codex_cli"},
            {"CLINE_ACTIVE", "cline"},
            {"GEMINI_CLI", "gemini_cli"},
            {"AUGMENT_AGENT", "auggie_cli"},
            {"OPENCODE", "opencode_client"},
            {"OPENCODE_CLIENT", "opencode_client"},
            {"TRAE_AI_SHELL_ID", "trae_ai"},
            {"GOOSE_TERMINAL", "goose"},
            {"GOOSE_AGENT", "goose"},
    };

    /**
     * @return the value for {@code client.env.agent}, or null if no agent is detected.
     */
    @Nullable
    static String getAgent() {
        try {
            for (String[] knownAgent : KNOWN_AGENTS) {
                if (normalize(EnvironmentProvider.getEnv(knownAgent[0])) != null) {
                    return knownAgent[1];
                }
            }
            String value = normalize(EnvironmentProvider.getEnv(GENERIC_AGENT_ENV_VAR));
            if (value == null) {
                return null;
            }
            if (value.equals("1") || value.equals("true")) {
                return GENERIC_AGENT_NAME;
            }
            return truncateToUtf8Bytes(value, MAX_AGENT_VALUE_BYTES);
        } catch (RuntimeException e) {
            // determining the agent must never cause a user-visible error
            return null;
        }
    }

    /**
     * Trims and lowercases the value.
     *
     * @return the normalized value, or null if the value is absent or empty after normalization.
     */
    @Nullable
    private static String normalize(@Nullable final String value) {
        if (value == null) {
            return null;
        }
        int start = 0;
        int end = value.length();
        while (start < end && isWhitespace(value.charAt(start))) {
            start++;
        }
        while (end > start && isWhitespace(value.charAt(end - 1))) {
            end--;
        }
        String normalized = value.substring(start, end).toLowerCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }

    // TODO once the baseline is Java 11+, replace the manual trimming in normalize and this helper with String.strip()
    private static boolean isWhitespace(final char c) {
        return Character.isWhitespace(c) || Character.isSpaceChar(c);
    }

    /**
     * Returns the longest prefix whose UTF-8 encoding is at most {@code maxBytes} bytes, never splitting a character.
     */
    private static String truncateToUtf8Bytes(final String value, final int maxBytes) {
        int bytes = 0;
        int index = 0;
        while (index < value.length()) {
            int codePoint = value.codePointAt(index);
            int charCount = Character.charCount(codePoint);
            int codePointBytes = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8).length;
            if (bytes + codePointBytes > maxBytes) {
                break;
            }
            bytes += codePointBytes;
            index += charCount;
        }
        return value.substring(0, index);
    }

    private AgentEnvironment() {
    }
}
