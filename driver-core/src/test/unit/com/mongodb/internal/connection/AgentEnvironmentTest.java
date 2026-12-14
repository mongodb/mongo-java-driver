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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * See <a href="https://github.com/mongodb/specifications/blob/master/source/mongodb-handshake/tests/README.md#test-3-test-that-agent-metadata-is-properly-captured">
 * Handshake prose tests</a>, "Test 3: Test that agent metadata is properly captured"
 */
class AgentEnvironmentTest {
    private static final String[] ALL_VARS = {
            "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CURSOR_AGENT", "CODEX_SANDBOX", "CLINE_ACTIVE", "GEMINI_CLI", "AUGMENT_AGENT",
            "OPENCODE", "OPENCODE_CLIENT", "TRAE_AI_SHELL_ID", "GOOSE_TERMINAL", "GOOSE_AGENT", "AI_AGENT"};

    /**
     * Runs {@link AgentEnvironment#getAgent()} with all agent variables unset except the given ones, so the environment of the
     * machine running the tests (which may itself be an agent) cannot affect the result.
     *
     * @param namesAndValues alternating environment variable names and values
     */
    private static String agentWith(final String... namesAndValues) {
        try (EnvironmentProvider.EnvironmentOverride env = EnvironmentProvider.envOverride()) {
            for (String name : ALL_VARS) {
                env.set(name, null);
            }
            for (int i = 0; i < namesAndValues.length; i += 2) {
                env.set(namesAndValues[i], namesAndValues[i + 1]);
            }
            return AgentEnvironment.getAgent();
        }
    }

    @DisplayName("Prose test 3, cases 1 and 2: known agent uses a fixed name regardless of the value")
    @ParameterizedTest
    @CsvSource({
            "CLAUDECODE, claude_code",
            "CLAUDE_CODE_ENTRYPOINT, claude_code",
            "CURSOR_AGENT, cursor",
            "CODEX_SANDBOX, codex_cli",
            "CLINE_ACTIVE, cline",
            "GEMINI_CLI, gemini_cli",
            "AUGMENT_AGENT, auggie_cli",
            "OPENCODE, opencode_client",
            "OPENCODE_CLIENT, opencode_client",
            "TRAE_AI_SHELL_ID, trae_ai",
            "GOOSE_TERMINAL, goose",
            "GOOSE_AGENT, goose"})
    void knownAgentsUseFixedNameRegardlessOfValue(final String variable, final String expected) {
        assertEquals(expected, agentWith(variable, "some-value-42"));
    }

    @DisplayName("Prose test 3, case 3: the first known agent wins")
    @Test
    void firstKnownAgentWins() {
        assertEquals("cursor", agentWith("GEMINI_CLI", "1", "CURSOR_AGENT", "1"));
    }

    @DisplayName("Prose test 3, case 4: a known agent wins over AI_AGENT")
    @Test
    void knownAgentWinsOverGenericVariable() {
        assertEquals("claude_code", agentWith("AI_AGENT", "custom-agent", "CLAUDECODE", "1"));
    }

    @DisplayName("Prose test 3, case 5: generic agent with a descriptive value")
    @Test
    void genericAgentReportsValue() {
        assertEquals("custom-agent", agentWith("AI_AGENT", "custom-agent"));
    }

    @DisplayName("Prose test 3, cases 6 and 7: generic agent with a boolean value, with or without whitespace")
    @ParameterizedTest
    @CsvSource({"true", "1", "TRUE", "' true '", "' 1 '"})
    void genericBooleanValuesReportAiAgent(final String value) {
        assertEquals("ai_agent", agentWith("AI_AGENT", value));
    }

    @DisplayName("Prose test 3, case 8: generic agent value is normalized")
    @Test
    void genericAgentValueIsNormalized() {
        assertEquals("claude-code_2-1-238_agent", agentWith("AI_AGENT", " Claude-Code_2-1-238_Agent "));
    }

    @DisplayName("Prose test 3, case 9: generic agent value is truncated to 64 bytes")
    @Test
    void genericAgentValueIsTruncatedTo64Bytes() {
        String hundred = Stream.generate(() -> "a").limit(100).collect(Collectors.joining());
        assertEquals(hundred.substring(0, 64), agentWith("AI_AGENT", hundred));
    }

    @DisplayName("Prose test 3, case 10: truncation does not split a character")
    @Test
    void truncationDoesNotSplitCharacters() {
        String sixtyThree = Stream.generate(() -> "a").limit(63).collect(Collectors.joining());
        assertEquals(sixtyThree, agentWith("AI_AGENT", sixtyThree + "é"));
        // a surrogate pair (4 bytes) that straddles the limit is dropped whole
        assertEquals(sixtyThree, agentWith("AI_AGENT", sixtyThree + "😀"));
        // a character that exactly fits is kept
        String sixtyTwo = sixtyThree.substring(1);
        assertEquals(sixtyTwo + "é", agentWith("AI_AGENT", sixtyTwo + "é" + "a"));
    }

    @DisplayName("Prose test 3, cases 11 and 12: empty and whitespace-only values are unset")
    @Test
    void emptyAndWhitespaceOnlyValuesAreUnset() {
        assertNull(agentWith("AI_AGENT", ""));
        assertNull(agentWith("AI_AGENT", "   "));
        assertNull(agentWith("CLAUDECODE", "  "));
        assertNull(agentWith("AI_AGENT", "\u00a0\u2003"));
    }

    @DisplayName("Prose test 3, case 13: no agent variables")
    @Test
    void noAgentVariables() {
        assertNull(agentWith());
        assertEquals(13, Arrays.stream(ALL_VARS).count());
    }
}
